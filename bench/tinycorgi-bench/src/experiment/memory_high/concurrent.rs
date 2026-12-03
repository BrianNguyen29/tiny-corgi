//! Two identical workloads under a preconfigured common memory ceiling.

use std::fs::{self, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use serde::Serialize;
use tinycorgi_core::platform::{ContainmentSpec, PlatformBackend, PreparedCommand};
use tinycorgi_protocol::LeaseId;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

use super::{
    CompareMemoryHighArgs, FIXTURE_ENV, JobMeasurement, ancestor_allows_limits, measure_job,
    parse_limit, psi_delta,
};
use crate::experiment::probe::{GitIoProbeEnv, ProbeTickRecord};
use crate::experiment::telemetry::{
    PreRunPressure, ScopeMemoryLimits, WorkerCgroupStats, sample_scope, wait_for_clean_settle,
};

const MIN_PROBE_SAMPLES: usize = 20;
const MIB: u64 = 1024 * 1024;

#[derive(Default)]
struct Measurements {
    arms: Vec<ConcurrentArm>,
    interrupted: bool,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct ConcurrentArm {
    round: usize,
    position: usize,
    configured_high_mib: Option<u64>,
    pre_run: PreRunPressure,
    error: Option<String>,
    #[serde(flatten)]
    measurement: Option<ConcurrentMeasurement>,
}

#[derive(Debug, Serialize)]
struct ConcurrentMeasurement {
    jobs: [Option<JobMeasurement>; 2],
    errors: [Option<String>; 2],
    ancestor_limits_confirmed: bool,
    overlap_ms: Option<u64>,
    successful_makespan_ms: Option<u64>,
    interrupted: bool,
    shared_peak_sampled_current_mib: Option<u64>,
    shared_peak_sampled_swap_mib: Option<u64>,
    shared_oom_kill_delta: Option<u64>,
    shared_max_events_delta: Option<u64>,
    shared_local_max_events_delta: Option<u64>,
    shared_local_oom_events_delta: Option<u64>,
    shared_pgsteal_pages_delta: Option<u64>,
    shared_psi_full_delta_us: Option<u64>,
    host_psi_full_delta_us: Option<u64>,
    probe_ticks: Vec<ProbeTickRecord>,
    probe_error: Option<String>,
}

impl ConcurrentMeasurement {
    fn eligible(&self) -> bool {
        !self.interrupted
            && self.errors.iter().all(Option::is_none)
            && self.ancestor_limits_confirmed
            && self.overlap_ms.is_some_and(|ms| ms > 0)
            && self.shared_oom_kill_delta.is_some()
            && self.shared_max_events_delta.is_some()
            && self.shared_local_max_events_delta.is_some()
            && self.shared_local_oom_events_delta.is_some()
            && self.shared_pgsteal_pages_delta.is_some()
            && self.shared_psi_full_delta_us.is_some()
            && self.host_psi_full_delta_us.is_some()
            && self.probe_error.is_none()
            && self.probe_ticks.iter().filter(|tick| tick.ok).count() >= MIN_PROBE_SAMPLES
    }
}

pub(super) async fn run(
    args: &CompareMemoryHighArgs,
    cmd: &PreparedCommand,
    backend: &dyn PlatformBackend,
    slice: &Path,
) -> anyhow::Result<()> {
    let slice = slice.canonicalize().context("resolve shared cgroup path")?;
    ensure!(
        slice.starts_with("/sys/fs/cgroup"),
        "expected a cgroup v2 slice path"
    );
    let name = slice
        .file_name()
        .and_then(|name| name.to_str())
        .context("slice name")?;
    ensure!(
        name.starts_with("tinycorgi_") && slice.extension().is_some_and(|ext| ext == "slice"),
        "expected a dedicated tinycorgi slice"
    );
    ensure!(
        std::env::var("TINYCORGI_SLICE").as_deref() == Ok(name),
        "TINYCORGI_SLICE must match the shared slice name"
    );
    let limits = ScopeMemoryLimits::read(&slice);
    let hard = args.memory_max_mib.get() * MIB;
    let swap = args.memory_swap_max_mib * MIB;
    ensure!(
        limits.high.as_deref() == Some("max")
            && limits
                .max
                .as_deref()
                .and_then(|max| max.parse::<u64>().ok())
                .is_some_and(|cap| cap >= hard)
            && limits
                .swap_max
                .as_deref()
                .and_then(|max| max.parse::<u64>().ok())
                .is_some_and(|cap| cap >= swap),
        "shared slice requires finite hard and swap caps at least as large as one job, with memory.high=max"
    );
    let host = backend.sample_host_pressure().await?;
    let output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&args.json_out)
        .with_context(|| format!("create {}", args.json_out.display()))?;
    let Measurements {
        arms,
        interrupted,
        error,
    } = match measure_rounds(args, cmd, backend, &slice, &limits).await {
        Ok(measurements) => measurements,
        Err(error) => Measurements {
            error: Some(format!("{error:#}")),
            ..Measurements::default()
        },
    };
    let (pairs, remainder) = arms.as_chunks::<2>();
    let complete = error.is_none()
        && !interrupted
        && remainder.is_empty()
        && pairs.len() == args.repeat.get()
        && arms.iter().all(|arm| {
            arm.measurement
                .as_ref()
                .is_some_and(ConcurrentMeasurement::eligible)
        });
    serde_json::to_writer_pretty(
        output,
        &serde_json::json!({
            "schema_version": 1,
            "label": args.label,
            "program": cmd.program,
            "args": cmd.args,
            "fixture_parameters": cmd.env_overrides.get(FIXTURE_ENV).and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok()),
            "workers": args.workers,
            "cpu_weight": 50,
            "host_memory_mib": host.mem_total_mb,
            "host_logical_cores": host.logical_cores,
            "shared_slice": slice,
            "shared_limits": limits,
            "control_memory_high_mib": args.memory_high_mib,
            "treatment_memory_high_mib": args.treatment_high_mib,
            "configured_memory_max_mib": args.memory_max_mib,
            "configured_memory_swap_max_mib": args.memory_swap_max_mib,
            "requested_pairs": args.repeat,
            "min_probe_samples": MIN_PROBE_SAMPLES,
            "interrupted": interrupted,
            "error": error,
            "comparison_complete": complete,
            "arms": arms,
        }),
    )?;
    if let Some(error) = error {
        anyhow::bail!(error);
    }
    Ok(())
}

async fn measure_rounds(
    args: &CompareMemoryHighArgs,
    cmd: &PreparedCommand,
    backend: &dyn PlatformBackend,
    slice: &Path,
    limits: &ScopeMemoryLimits,
) -> anyhow::Result<Measurements> {
    let probe = Arc::new(GitIoProbeEnv::create()?);
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut measurements = Measurements::default();
    'rounds: for round in 1..=args.repeat.get() {
        let control = Some(args.memory_high_mib.get());
        let treatment = args.treatment_high_mib.map(std::num::NonZeroU64::get);
        let order = if round % 2 == 1 {
            [control, treatment]
        } else {
            [treatment, control]
        };
        for (index, high) in order.into_iter().enumerate() {
            let pre_run = tokio::select! {
                result = wait_for_clean_settle(backend, Duration::from_secs(args.settle_secs.get()), true) => result,
                _ = interrupt.recv() => { measurements.interrupted = true; break 'rounds; }
                _ = terminate.recv() => { measurements.interrupted = true; break 'rounds; }
            };
            eprintln!(
                "[W1 concurrent] round {round} high={high:?} settled={}",
                pre_run.settled_cleanly
            );
            let mut arm = ConcurrentArm {
                round,
                position: index + 1,
                configured_high_mib: high,
                pre_run,
                error: None,
                measurement: None,
            };
            if arm.pre_run.settled_cleanly {
                let specs = [0, 1].map(|job| {
                    Ok::<_, anyhow::Error>(ContainmentSpec {
                        lease_id: LeaseId::try_new(format!(
                            "tc_high_pair_{}_{}_{}_{}",
                            std::process::id(),
                            round,
                            index,
                            job
                        ))?,
                        memory_high_mb: high,
                        memory_max_mb: Some(args.memory_max_mib.get()),
                        memory_swap_max_mb: Some(args.memory_swap_max_mib),
                        cpu_weight: 50,
                    })
                });
                let [first, second] = specs;
                let result = async {
                    measure_arm(
                        backend, cmd, [first?, second?], &probe, (slice, limits),
                        Duration::from_secs(args.timeout_secs.get()),
                        async { tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} } },
                    ).await
                }.await;
                match result {
                    Ok(result) => arm.measurement = Some(result),
                    Err(error) => arm.error = Some(format!("{error:#}")),
                }
            }
            if let Some(result) = &arm.measurement {
                measurements.interrupted = result.interrupted;
                if result
                    .jobs
                    .iter()
                    .flatten()
                    .any(|job| job.cleanup_error.is_some() || job.wait_error.is_some())
                {
                    measurements.error = Some("could not confirm all workloads were reaped".into());
                }
                eprintln!(
                    "[W1 concurrent] round {round} high={high:?} makespan={:?} overlap={:?} errors={:?}",
                    result.successful_makespan_ms, result.overlap_ms, result.errors
                );
            }
            if let Some(error) = &arm.error {
                measurements.error = Some(error.clone());
            }
            measurements.arms.push(arm);
            if measurements.interrupted || measurements.error.is_some() {
                break 'rounds;
            }
        }
    }
    Ok(measurements)
}

async fn measure_arm(
    backend: &dyn PlatformBackend,
    cmd: &PreparedCommand,
    specs: [ContainmentSpec; 2],
    probe: &Arc<GitIoProbeEnv>,
    shared: (&Path, &ScopeMemoryLimits),
    limit: Duration,
    cancel: impl Future<Output = ()>,
) -> anyhow::Result<ConcurrentMeasurement> {
    let (slice, limits) = shared;
    let parent_before = sample_scope(slice).context("read shared scope before arm")?;
    let expected_limits = ScopeMemoryLimits {
        high: Some(
            specs[0]
                .memory_high_mb
                .map_or_else(|| "max".into(), |value| (value * MIB).to_string()),
        ),
        max: Some(
            (specs[0]
                .memory_max_mb
                .context("missing per-job MemoryMax")?
                * MIB)
                .to_string(),
        ),
        swap_max: Some(
            (specs[0]
                .memory_swap_max_mb
                .context("missing per-job swap cap")?
                * MIB)
                .to_string(),
        ),
    };
    let host_before = fs::read_to_string("/proc/pressure/memory").ok();
    let stop = Arc::new(AtomicBool::new(false));
    let probe_task = probe.spawn_probe(Duration::from_secs(1), Arc::clone(&stop));
    let (results, mut samples, interrupted) =
        run_jobs(backend, cmd, specs, slice, limit, cancel).await;
    stop.store(true, Ordering::Relaxed);
    let host_after = fs::read_to_string("/proc/pressure/memory").ok();
    let parent_after = sample_scope(slice).unwrap_or_default();
    samples.merge(&parent_after);
    let (probe_ticks, probe_error) = match probe_task.await {
        Ok(ticks) => (ticks, None),
        Err(error) => (Vec::new(), Some(error.to_string())),
    };
    let errors = results
        .each_ref()
        .map(|result| result.as_ref().err().map(|error| format!("{error:#}")));
    let jobs = results.map(Result::ok);
    let (ancestor_limits_confirmed, overlap_ms, successful_makespan_ms) =
        confirm_jobs(&jobs, slice, limits, &expected_limits);
    let delta = |before: Option<u64>, after: Option<u64>| after?.checked_sub(before?);
    Ok(ConcurrentMeasurement {
        jobs,
        errors,
        ancestor_limits_confirmed,
        overlap_ms,
        successful_makespan_ms,
        interrupted,
        shared_peak_sampled_current_mib: samples.observation.peak_sampled_current_mib,
        shared_peak_sampled_swap_mib: samples.observation.peak_sampled_swap_mib,
        shared_oom_kill_delta: delta(parent_before.oom_kill_events, parent_after.oom_kill_events),
        shared_max_events_delta: delta(parent_before.max_events, parent_after.max_events),
        shared_local_max_events_delta: delta(
            parent_before.observation.local_max_events,
            parent_after.observation.local_max_events,
        ),
        shared_local_oom_events_delta: delta(
            parent_before.observation.local_oom_events,
            parent_after.observation.local_oom_events,
        ),
        shared_pgsteal_pages_delta: delta(
            parent_before.observation.pgsteal_pages,
            parent_after.observation.pgsteal_pages,
        ),
        shared_psi_full_delta_us: delta(
            parent_before.observation.psi_full_total_us,
            parent_after.observation.psi_full_total_us,
        ),
        host_psi_full_delta_us: psi_delta(host_before.as_deref(), host_after.as_deref(), "full"),
        probe_ticks,
        probe_error,
    })
}

async fn run_jobs(
    backend: &dyn PlatformBackend,
    cmd: &PreparedCommand,
    [first, second]: [ContainmentSpec; 2],
    slice: &Path,
    limit: Duration,
    cancel: impl Future<Output = ()>,
) -> ([anyhow::Result<JobMeasurement>; 2], WorkerCgroupStats, bool) {
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let wait_cancel = |mut rx: watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|cancelled| *cancelled).await;
    };
    let release = Instant::now();
    let mut samples = WorkerCgroupStats::default();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let batch = async {
        tokio::join!(
            measure_job(
                backend,
                cmd.clone(),
                first,
                limit,
                release,
                wait_cancel(cancel_rx.clone())
            ),
            measure_job(
                backend,
                cmd.clone(),
                second,
                limit,
                release,
                wait_cancel(cancel_rx)
            ),
        )
    };
    tokio::pin!(batch, cancel);
    let mut interrupted = false;
    let (first, second) = loop {
        tokio::select! {
            results = &mut batch => break results,
            () = &mut cancel, if !interrupted => {
                interrupted = true;
                let _ = cancel_tx.send(true);
            }
            _ = tick.tick() => if let Some(sample) = sample_scope(slice) { samples.merge(&sample); },
        }
    };
    ([first, second], samples, interrupted)
}

fn confirm_jobs(
    jobs: &[Option<JobMeasurement>; 2],
    slice: &Path,
    limits: &ScopeMemoryLimits,
    expected_limits: &ScopeMemoryLimits,
) -> (bool, Option<u64>, Option<u64>) {
    match jobs {
        [Some(a), Some(b)] => {
            let confirmed = a.ancestor_limits == b.ancestor_limits
                && a.ancestor_limits
                    .keys()
                    .next_back()
                    .is_some_and(|parent| parent == slice)
                && a.ancestor_limits.get(slice) == Some(limits)
                && a.ancestor_limits
                    .iter()
                    .filter(|(path, _)| *path != slice)
                    .all(|(_, actual)| {
                        ancestor_allows_limits(
                            actual,
                            parse_limit(limits.max.as_deref()).unwrap_or(u64::MAX),
                            parse_limit(limits.swap_max.as_deref()).unwrap_or(u64::MAX),
                        )
                    })
                && [a, b].into_iter().all(|j| {
                    &j.applied_limits == expected_limits
                        && j.applied_cpu_weight == Some(50)
                        && j.has_required_telemetry()
                });
            let overlap = a
                .exited_ms
                .min(b.exited_ms)
                .saturating_sub(a.started_ms.max(b.started_ms));
            let successful = [a, b]
                .into_iter()
                .all(|j| j.successful_makespan_ms.is_some());
            (
                confirmed,
                Some(overlap),
                successful.then_some(a.exited_ms.max(b.exited_ms)),
            )
        }
        _ => (false, None, None),
    }
}
