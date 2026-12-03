//! Two identical workloads under a preconfigured common memory ceiling.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use serde::Serialize;
use tinycorgi_core::platform::{ContainmentSpec, PlatformBackend, PreparedCommand};
use tinycorgi_protocol::LeaseId;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

use super::live::{
    self, ActionStatus, LiveArm, LiveConfig, LiveControllerReport, LiveControllerTask,
    LiveTreatment, ThawState,
};
use super::{
    CompareMemoryHighArgs, FIXTURE_ENV, JobMeasurement, ancestor_allows_limits, measure_job,
    parse_limit, psi_delta,
};
use crate::experiment::probe::{
    GitIoProbeEnv, GitIoProbeSummary, ProbeTickRecord, summarize_probe_ticks,
};
use crate::experiment::telemetry::{
    PreRunPressure, ScopeMemoryLimits, WorkerCgroupStats, sample_scope, wait_for_clean_settle,
};

const MIN_PROBE_SAMPLES: usize = 20;
const MIB: u64 = 1024 * 1024;

/// The three `MemoryHigh` arms of the opt-in R2.1 block comparison.
#[derive(Debug, Clone, Copy, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum BlockArm {
    Control,
    Treatment,
    Max,
}

impl BlockArm {
    /// Every arm, in the order the block report lists them.
    const ALL: [Self; 3] = [Self::Control, Self::Treatment, Self::Max];

    /// Configured `memory.high` in MiB; `None` leaves the scope at `max`.
    fn high_mib(self, args: &CompareMemoryHighArgs) -> Option<u64> {
        match self {
            Self::Control => Some(args.memory_high_mib.get()),
            Self::Treatment => args.treatment_high_mib.map(std::num::NonZeroU64::get),
            Self::Max => None,
        }
    }

    /// Report slug for this arm.
    const fn label(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Treatment => "treatment",
            Self::Max => "max",
        }
    }
}

/// Six balanced orders: every arm occupies every position twice and precedes each other arm twice,
/// so a reference block needs a multiple of six rounds.
pub(super) const BLOCK_ORDERS: [[BlockArm; 3]; 6] = {
    use BlockArm::{Control as C, Max as M, Treatment as T};
    [
        [C, T, M],
        [T, M, C],
        [M, C, T],
        [T, C, M],
        [C, M, T],
        [M, T, C],
    ]
};

/// One arm position of a round, resolved to the `memory.high` it configures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PlannedArm {
    /// Serialized arm label; absent outside the block so the pair report keeps its shape.
    label: Option<BlockArm>,
    high_mib: Option<u64>,
    offset_ms: Option<u64>,
    /// Whether this position runs the opt-in live controller it is paired against.
    live: bool,
}

/// Orders one round's arms: the six balanced block permutations, or the alternating A/B pair.
/// Rounds are numbered from one.
fn plan_round(args: &CompareMemoryHighArgs, round: usize) -> Vec<PlannedArm> {
    if args.three_way_block {
        return BLOCK_ORDERS[(round - 1) % BLOCK_ORDERS.len()]
            .into_iter()
            .map(|arm| PlannedArm {
                label: Some(arm),
                high_mib: arm.high_mib(args),
                offset_ms: None,
                live: false,
            })
            .collect();
    }
    let control = PlannedArm {
        label: None,
        high_mib: Some(args.memory_high_mib.get()),
        offset_ms: args.compare_offset_ms.map(|_| 0),
        live: false,
    };
    let contrast = PlannedArm {
        label: None,
        high_mib: if args.compare_offset_ms.is_some() || args.live_controller.is_some() {
            // Both arms keep one static high: only the live controller or the release
            // offset differs between them.
            control.high_mib
        } else {
            args.treatment_high_mib.map(std::num::NonZeroU64::get)
        },
        offset_ms: args.compare_offset_ms.map(std::num::NonZeroU64::get),
        // The live treatment is paired against the same static high, so only this
        // position differs between the two arms of a round.
        live: args.live_controller.is_some(),
    };
    if round % 2 == 1 {
        vec![control, contrast]
    } else {
        vec![contrast, control]
    }
}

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
    /// Block arm label; absent in the two-arm comparison so the pair report keeps its schema.
    #[serde(skip_serializing_if = "Option::is_none")]
    arm: Option<BlockArm>,
    /// Opt-in live treatment this position ran; absent on the static arms.
    #[serde(skip_serializing_if = "Option::is_none")]
    live_treatment: Option<LiveTreatment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    second_job_offset_ms: Option<u64>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    phase_trace: Option<PhaseTrace>,
    /// Structured R3 evidence: capabilities, decisions, sysfs reads and final thaw state.
    #[serde(skip_serializing_if = "Option::is_none")]
    live_controller: Option<LiveControllerReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cleanup_watchdog_error: Option<String>,
    probe_ticks: Vec<ProbeTickRecord>,
    probe_error: Option<String>,
}

const PHASE_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);
const MAX_PHASE_SAMPLES: usize = 10_000;

#[derive(Debug, Default, Serialize)]
struct PhaseTrace {
    samples: Vec<PhaseSample>,
    truncated: bool,
}

#[derive(Debug, Serialize)]
struct PhaseSample {
    elapsed_ms: u64,
    shared: Option<PhaseScope>,
    jobs: [Option<PhaseScope>; 2],
}

#[derive(Debug, Serialize)]
struct PhaseScope {
    current_mib: Option<u64>,
    peak_mib: Option<u64>,
    swap_mib: Option<u64>,
    high_events: Option<u64>,
    local_max_events: Option<u64>,
    oom_kill_events: Option<u64>,
    memory_psi_full_total_us: Option<u64>,
    pgsteal_pages: Option<u64>,
}

impl From<&WorkerCgroupStats> for PhaseScope {
    fn from(stats: &WorkerCgroupStats) -> Self {
        Self {
            current_mib: stats.observation.peak_sampled_current_mib,
            peak_mib: stats.peak_mb,
            swap_mib: stats.observation.peak_sampled_swap_mib,
            high_events: stats.high_events,
            local_max_events: stats.observation.local_max_events,
            oom_kill_events: stats.oom_kill_events,
            memory_psi_full_total_us: stats.observation.psi_full_total_us,
            pgsteal_pages: stats.observation.pgsteal_pages,
        }
    }
}

impl ConcurrentMeasurement {
    fn eligible(&self) -> bool {
        !self.interrupted
            && self.cleanup_watchdog_error.is_none()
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
    let limits = validate_slice(args, &slice)?;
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
    let block = args.three_way_block.then(|| block_report(args, &arms));
    let complete = !args.shared_slice_smoke
        && if let Some(block) = &block {
            error.is_none() && !interrupted && block.coverage.complete(args.repeat.get())
        } else {
            let (pairs, remainder) = arms.as_chunks::<2>();
            error.is_none()
                && !interrupted
                && remainder.is_empty()
                && pairs.len() == args.repeat.get()
                && arms.iter().all(|arm| {
                    arm.measurement
                        .as_ref()
                        .is_some_and(ConcurrentMeasurement::eligible)
                })
        };
    let mut report = serde_json::json!({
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
    });
    if let Some(block) = &block {
        report["three_way_block"] = serde_json::to_value(block)?;
    }
    if args.shared_slice_smoke {
        report["shared_slice_smoke"] = serde_json::json!(true);
    }
    if args.live_controller.is_some() {
        annotate_live_report(&mut report, &arms, args, complete);
    }
    if let Some(offset) = args.compare_offset_ms {
        report["offset_probe_interval_ms"] =
            serde_json::json!(super::millis(OFFSET_PROBE_INTERVAL));
        let (comparisons, excluded) = if args.shared_slice_smoke {
            (Vec::new(), Vec::new())
        } else {
            offset_comparisons(&arms)
        };
        report["comparison_complete"] =
            serde_json::json!(complete && comparisons.len() == args.repeat.get());
        report["compare_offset_ms"] = serde_json::json!(offset);
        report["offset_comparisons"] = serde_json::json!(comparisons);
        report["offset_exclusions"] = serde_json::json!(excluded);
    }
    serde_json::to_writer_pretty(output, &report)?;
    if let Some(error) = error {
        anyhow::bail!(error);
    }
    Ok(())
}

fn validate_slice(args: &CompareMemoryHighArgs, slice: &Path) -> anyhow::Result<ScopeMemoryLimits> {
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
    let limits = ScopeMemoryLimits::read(slice);
    let cap_at_least = |limit: Option<&str>, minimum| {
        limit
            .and_then(|value| value.parse::<u64>().ok())
            .is_some_and(|cap| cap >= minimum)
    };
    ensure!(
        limits.high.as_deref() == Some("max")
            && cap_at_least(limits.max.as_deref(), args.memory_max_mib.get() * MIB)
            && cap_at_least(limits.swap_max.as_deref(), args.memory_swap_max_mib * MIB),
        "shared slice requires finite hard and swap caps at least as large as one job, with memory.high=max"
    );
    Ok(limits)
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
        for (index, planned) in plan_round(args, round).into_iter().enumerate() {
            let high = planned.high_mib;
            let pre_run = tokio::select! {
                result = wait_for_clean_settle(backend, Duration::from_secs(args.settle_secs.get()), true) => result,
                _ = interrupt.recv() => { measurements.interrupted = true; break 'rounds; }
                _ = terminate.recv() => { measurements.interrupted = true; break 'rounds; }
            };
            eprintln!(
                "[W1 concurrent] round {round} arm={} high={high:?} settled={}",
                planned.label.map_or("-", BlockArm::label),
                pre_run.settled_cleanly
            );
            let live_treatment = if planned.live {
                args.live_controller
            } else {
                None
            };
            let mut arm = ConcurrentArm {
                round,
                position: index + 1,
                arm: planned.label,
                live_treatment,
                second_job_offset_ms: planned.offset_ms,
                configured_high_mib: high,
                pre_run,
                error: None,
                measurement: None,
            };
            if arm.pre_run.settled_cleanly || args.shared_slice_smoke {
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
                        ArmTiming::new(args, &planned),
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
                if let Some(error) = &result.cleanup_watchdog_error {
                    measurements.error = Some(error.clone());
                } else if result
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

const OFFSET_PROBE_INTERVAL: Duration = Duration::from_millis(200);

struct ArmTiming {
    limit: Duration,
    probe_interval: Duration,
    offset: Duration,
    record_phases: bool,
    ready_scopes: Option<Arc<[AtomicBool; 2]>>,
    watch_scope_owner: bool,
    /// Opt-in live treatment this arm runs; absent on the static control arm.
    live: Option<LiveArm>,
}

impl ArmTiming {
    fn new(args: &CompareMemoryHighArgs, planned: &PlannedArm) -> Self {
        Self {
            limit: Duration::from_secs(args.timeout_secs.get()),
            offset: Duration::from_millis(planned.offset_ms.unwrap_or(0)),
            record_phases: args.three_way_block || planned.offset_ms.is_some(),
            probe_interval: if planned.offset_ms.is_some() {
                OFFSET_PROBE_INTERVAL
            } else {
                Duration::from_secs(1)
            },
            ready_scopes: None,
            watch_scope_owner: args.live_controller.is_some(),
            live: planned.live.then(|| LiveArm::from_args(args)).flatten(),
        }
    }
}

async fn measure_arm(
    backend: &dyn PlatformBackend,
    cmd: &PreparedCommand,
    specs: [ContainmentSpec; 2],
    probe: &Arc<GitIoProbeEnv>,
    shared: (&Path, &ScopeMemoryLimits),
    mut timing: ArmTiming,
    cancel: impl Future<Output = ()>,
) -> anyhow::Result<ConcurrentMeasurement> {
    let (slice, limits) = shared;
    let parent_before = sample_scope(slice).context("read shared scope before arm")?;
    let expected_limits = expected_scope_limits(&specs[0]);
    let watchdog = timing
        .watch_scope_owner
        .then(|| live::ScopeWatchdog::start(slice, &scope_units(&specs)))
        .transpose()?;
    let host_before = fs::read_to_string("/proc/pressure/memory").ok();
    let stop = Arc::new(AtomicBool::new(false));
    let release = Instant::now();
    let probe_task = probe.spawn_probe_from(
        timing.probe_interval,
        Arc::clone(&stop),
        timing.record_phases.then_some(release),
    );
    let controller = timing.live.map(|live| {
        let ready = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
        timing.ready_scopes = Some(Arc::clone(&ready));
        LiveControllerTask::spawn(live_config(live, &specs, slice, ready))
    });
    let ConcurrentJobs {
        results,
        mut samples,
        interrupted,
        phase_trace,
    } = run_jobs(backend, cmd, specs, slice, timing, release, cancel).await;
    // Stop the controller before the arm reads its final sysfs state, so a frozen scope is
    // thawed and reported even when the arm ended on its deadline, a cancel or an error.
    let live_controller = match controller {
        Some(controller) => Some(controller.finish(live::LIVE_STOP_GRACE).await),
        None => None,
    };
    stop.store(true, Ordering::Relaxed);
    let cleanup_watchdog_error = match watchdog {
        Some(watchdog) => watchdog
            .finish()
            .await
            .err()
            .map(|error| format!("{error:#}")),
        None => None,
    };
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
        phase_trace,
        live_controller,
        cleanup_watchdog_error,
        probe_ticks,
        probe_error,
    })
}

fn expected_scope_limits(spec: &ContainmentSpec) -> ScopeMemoryLimits {
    let format_limit = |limit: Option<u64>| {
        Some(limit.map_or_else(|| "max".into(), |value| (value * MIB).to_string()))
    };
    ScopeMemoryLimits {
        high: format_limit(spec.memory_high_mb),
        max: format_limit(spec.memory_max_mb),
        swap_max: format_limit(spec.memory_swap_max_mb),
    }
}

fn scope_units(specs: &[ContainmentSpec; 2]) -> [String; 2] {
    specs
        .each_ref()
        .map(|spec| format!("tinycorgi-{}.scope", spec.lease_id.as_str()))
}

struct ConcurrentJobs {
    results: [anyhow::Result<JobMeasurement>; 2],
    samples: WorkerCgroupStats,
    interrupted: bool,
    phase_trace: Option<PhaseTrace>,
}

/// Resolves one live arm against the two scopes it created under the shared slice.
fn live_config(
    live: LiveArm,
    specs: &[ContainmentSpec; 2],
    slice: &Path,
    ready_scopes: Arc<[AtomicBool; 2]>,
) -> LiveConfig {
    LiveConfig {
        treatment: live.treatment,
        slice: slice.to_path_buf(),
        ready_scopes,
        cgroup_root: PathBuf::from(live::CGROUP_ROOT),
        units: scope_units(specs),
        systemctl: live::systemctl_program(),
        shell: live::shell_program(),
        job_hard_bytes: specs[0].memory_max_mb.map_or(u64::MAX, |mib| mib * MIB),
        reserve_bytes: live.reserve_bytes,
        max_step_bytes: live.max_step_bytes,
        pulse: live.pulse,
        freeze_duration: live.freeze_duration,
        action_timeout: live.action_timeout,
    }
}

async fn run_jobs(
    backend: &dyn PlatformBackend,
    cmd: &PreparedCommand,
    [first, second]: [ContainmentSpec; 2],
    slice: &Path,
    timing: ArmTiming,
    release: Instant,
    cancel: impl Future<Output = ()>,
) -> ConcurrentJobs {
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let wait_cancel = |mut rx: watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|cancelled| *cancelled).await;
    };
    let mut samples = WorkerCgroupStats::default();
    let mut phase_trace = timing.record_phases.then(PhaseTrace::default);
    let phase_paths = [&first, &second]
        .map(|spec| slice.join(format!("tinycorgi-{}.scope", spec.lease_id.as_str())));
    let mut tick = tokio::time::interval(PHASE_SAMPLE_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let scope_ready = |index: usize, path: &Path| {
        if let Some(ready) = &timing.ready_scopes
            && path == phase_paths[index]
        {
            ready[index].store(true, Ordering::Release);
        }
    };
    let batch = async {
        tokio::join!(
            measure_job(
                backend,
                cmd.clone(),
                first,
                timing.limit,
                release,
                wait_cancel(cancel_rx.clone()),
                |path| scope_ready(0, path),
            ),
            async {
                if !timing.offset.is_zero() {
                    tokio::select! {
                        () = wait_cancel(cancel_rx.clone()) => anyhow::bail!("second job cancelled before its release"),
                        () = tokio::time::sleep_until(tokio::time::Instant::from_std(release) + timing.offset) => {},
                    }
                    ensure!(
                        !*cancel_rx.borrow(),
                        "second job cancelled before its release"
                    );
                }
                measure_job(
                    backend,
                    cmd.clone(),
                    second,
                    timing.limit,
                    release,
                    wait_cancel(cancel_rx),
                    |path| scope_ready(1, path),
                )
                .await
            },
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
            _ = tick.tick() => {
                let sample = sample_scope(slice);
                if let Some(trace) = &mut phase_trace {
                    if trace.samples.len() < MAX_PHASE_SAMPLES {
                        trace.samples.push(PhaseSample {
                            elapsed_ms: super::millis(release.elapsed()),
                            shared: sample.as_ref().map(PhaseScope::from),
                            jobs: phase_paths.each_ref().map(|path| sample_scope(path).as_ref().map(PhaseScope::from)),
                        });
                    } else {
                        trace.truncated = true;
                    }
                }
                if let Some(sample) = sample {
                    samples.merge(&sample);
                }
            },
        }
    };
    ConcurrentJobs {
        results: [first, second],
        samples,
        interrupted,
        phase_trace,
    }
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

/// Raw order and coverage evidence for the three-arm block, kept apart from its paired ratios.
#[derive(Debug, Serialize)]
struct BlockReport {
    orders: [[BlockArm; 3]; 6],
    requested_rounds: usize,
    coverage: BlockCoverage,
    comparisons: Vec<BlockComparison>,
}

/// Which block rounds ran, which produced complete telemetry, and which entered a ratio.
#[derive(Debug, Serialize)]
struct BlockCoverage {
    attempted_rounds: Vec<usize>,
    covered_rounds: Vec<usize>,
    eligible_rounds: Vec<usize>,
    all_orders_measured: bool,
    excluded_rounds: Vec<BlockExclusion>,
}

impl BlockCoverage {
    /// Every requested round ran all three arms with complete telemetry across all six orders.
    fn complete(&self, requested_rounds: usize) -> bool {
        self.attempted_rounds.len() == requested_rounds
            && self.eligible_rounds.len() == requested_rounds
            && self.all_orders_measured
    }
}

/// A round kept in `arms` but excluded from the ratios, with the reason why.
#[derive(Debug, Serialize)]
struct BlockExclusion {
    round: usize,
    order: Vec<&'static str>,
    reasons: Vec<String>,
}

/// One round's paired ratios against the finite control arm.
#[derive(Debug, Serialize)]
struct BlockComparison {
    round: usize,
    order: Vec<&'static str>,
    order_position: BTreeMap<&'static str, usize>,
    probe_samples: BTreeMap<&'static str, usize>,
    control_probe_p95_ms: f64,
    treatment_probe_p95_ms: f64,
    max_probe_p95_ms: f64,
    treatment_p95_ratio: f64,
    max_p95_ratio: f64,
    control_makespan_ms: u64,
    treatment_makespan_ms: u64,
    max_makespan_ms: u64,
    treatment_makespan_ratio: f64,
    max_makespan_ratio: f64,
}

/// One arm's Git/I/O probe p95 and successful makespan inside a block round.
#[derive(Debug, Clone, Copy)]
struct ArmSample {
    probes: usize,
    p95_ms: f64,
    makespan_ms: u64,
}

fn block_report(args: &CompareMemoryHighArgs, arms: &[ConcurrentArm]) -> BlockReport {
    let mut coverage = BlockCoverage {
        attempted_rounds: Vec::new(),
        covered_rounds: Vec::new(),
        eligible_rounds: Vec::new(),
        all_orders_measured: false,
        excluded_rounds: Vec::new(),
    };
    let mut comparisons = Vec::new();
    for (round, round_arms) in rounds_by_index(arms) {
        coverage.attempted_rounds.push(round);
        if round_arms.len() == BlockArm::ALL.len()
            && round_arms.iter().all(|arm| arm.measurement.is_some())
        {
            coverage.covered_rounds.push(round);
        }
        let comparison = if args.shared_slice_smoke {
            Err(vec!["smoke arms are not scored".into()])
        } else {
            block_comparison(round, &round_arms)
        };
        match comparison {
            Ok(comparison) => {
                coverage.eligible_rounds.push(round);
                comparisons.push(comparison);
            }
            Err(reasons) => coverage.excluded_rounds.push(BlockExclusion {
                round,
                order: BLOCK_ORDERS[(round - 1) % BLOCK_ORDERS.len()]
                    .map(BlockArm::label)
                    .to_vec(),
                reasons,
            }),
        }
    }
    coverage.all_orders_measured = (0..BLOCK_ORDERS.len()).all(|order| {
        coverage
            .covered_rounds
            .iter()
            .any(|round| (round - 1) % BLOCK_ORDERS.len() == order)
    });
    BlockReport {
        orders: BLOCK_ORDERS,
        requested_rounds: args.repeat.get(),
        coverage,
        comparisons,
    }
}

fn rounds_by_index(arms: &[ConcurrentArm]) -> BTreeMap<usize, Vec<&ConcurrentArm>> {
    let mut rounds: BTreeMap<usize, Vec<&ConcurrentArm>> = BTreeMap::new();
    for arm in arms {
        rounds.entry(arm.round).or_default().push(arm);
    }
    rounds
}

/// Pairs one round's three arms, or lists why the round cannot enter a ratio.
fn block_comparison(round: usize, arms: &[&ConcurrentArm]) -> Result<BlockComparison, Vec<String>> {
    let mut reasons = Vec::new();
    let mut samples = Vec::new();
    let mut order = Vec::new();
    let mut order_position = BTreeMap::new();
    for arm in arms {
        let Some(label) = arm.arm else {
            reasons.push(format!("position {} has no block arm", arm.position));
            continue;
        };
        order.push(label.label());
        order_position.insert(label.label(), arm.position);
        match &arm.measurement {
            Some(measurement) => match arm_sample(measurement) {
                Err(reason) => reasons.push(format!("{}: {reason}", label.label())),
                Ok(_) if !measurement.eligible() => reasons.push(format!(
                    "{}: incomplete shared-slice telemetry",
                    label.label()
                )),
                Ok(sample) => samples.push((label, sample)),
            },
            None => reasons.push(match &arm.error {
                Some(error) => format!("{}: {error}", label.label()),
                None => format!("{}: no measurement", label.label()),
            }),
        }
    }
    for arm in BlockArm::ALL {
        if !order.contains(&arm.label()) {
            reasons.push(format!("{}: arm not recorded", arm.label()));
        }
    }
    let find = |arm: BlockArm| {
        samples
            .iter()
            .find(|(label, _)| *label == arm)
            .map(|(_, sample)| *sample)
    };
    match (
        find(BlockArm::Control),
        find(BlockArm::Treatment),
        find(BlockArm::Max),
    ) {
        (Some(control), Some(treatment), Some(max)) if reasons.is_empty() => Ok(BlockComparison {
            round,
            order,
            order_position,
            probe_samples: [
                (BlockArm::Control, control.probes),
                (BlockArm::Treatment, treatment.probes),
                (BlockArm::Max, max.probes),
            ]
            .into_iter()
            .map(|(arm, probes)| (arm.label(), probes))
            .collect(),
            control_probe_p95_ms: control.p95_ms,
            treatment_probe_p95_ms: treatment.p95_ms,
            max_probe_p95_ms: max.p95_ms,
            treatment_p95_ratio: treatment.p95_ms / control.p95_ms,
            max_p95_ratio: max.p95_ms / control.p95_ms,
            control_makespan_ms: control.makespan_ms,
            treatment_makespan_ms: treatment.makespan_ms,
            max_makespan_ms: max.makespan_ms,
            treatment_makespan_ratio: ratio_u64(treatment.makespan_ms, control.makespan_ms),
            max_makespan_ratio: ratio_u64(max.makespan_ms, control.makespan_ms),
        }),
        _ => Err(reasons),
    }
}

fn annotate_live_report(
    report: &mut serde_json::Value,
    arms: &[ConcurrentArm],
    args: &CompareMemoryHighArgs,
    complete: bool,
) {
    let mut comparisons = Vec::new();
    let mut excluded = Vec::new();
    for (round, arms) in rounds_by_index(arms) {
        let comparison = if args.shared_slice_smoke {
            Err("smoke arms are not scored")
        } else {
            live_comparison(round, &arms)
        };
        match comparison {
            Ok(measurement) => comparisons.push(measurement),
            Err(reason) => excluded.push(serde_json::json!({"round": round, "reason": reason})),
        }
    }
    report["comparison_complete"] =
        serde_json::json!(complete && comparisons.len() == args.repeat.get());
    report["live_controller"] = serde_json::json!({
        "treatment": args.live_controller,
        "pulse_ms": args.live_pulse_ms,
        "reserve_mib": args.live_reserve_mib,
        "max_step_mib": args.live_max_step_mib,
        "freeze_ms": args.live_freeze_ms,
        "comparisons": comparisons,
        "exclusions": excluded,
    });
}

fn live_comparison(
    round: usize,
    arms: &[&ConcurrentArm],
) -> Result<serde_json::Value, &'static str> {
    let collect = |treated: bool| {
        arms.iter()
            .find(|arm| arm.live_treatment.is_some() == treated)
            .and_then(|arm| arm.measurement.as_ref())
            .filter(|arm| arm.eligible())
            .ok_or("missing eligible control or treatment measurement")
    };
    let (control, treatment) = (collect(false)?, collect(true)?);
    let controller = treatment
        .live_controller
        .as_ref()
        .ok_or("missing live controller report")?;
    if !controller.capabilities.missing.is_empty()
        || controller.error.is_some()
        || controller
            .thaw
            .iter()
            .any(|thaw| matches!(thaw, ThawState::ThawFailed(_)))
        || controller.actions.iter().any(|action| {
            matches!(
                action.status,
                ActionStatus::Timeout | ActionStatus::Failed | ActionStatus::Unsupported
            )
        })
    {
        return Err("live controller capability, action or cleanup failed");
    }
    if !controller.actions.iter().any(|action| {
        matches!(
            action.status,
            ActionStatus::Applied | ActionStatus::FrozenThawed
        )
    }) {
        return Err("no confirmed runtime action");
    }
    if [control, treatment].iter().any(|arm| {
        arm.shared_oom_kill_delta != Some(0) || arm.shared_local_oom_events_delta != Some(0)
    }) {
        return Err("shared slice recorded an OOM");
    }
    let (base, test) = (arm_sample(control)?, arm_sample(treatment)?);
    let base_psi = control
        .shared_psi_full_delta_us
        .ok_or("missing control PSI")?;
    let test_psi = treatment
        .shared_psi_full_delta_us
        .ok_or("missing treatment PSI")?;
    Ok(serde_json::json!({
        "round": round,
        "probe_samples": [base.probes, test.probes],
        "p95_ratio": test.p95_ms / base.p95_ms,
        "makespan_ratio": ratio_u64(test.makespan_ms, base.makespan_ms),
        "parent_psi_full_total_ratio": (base_psi > 0).then(|| ratio_u64(test_psi, base_psi)),
        "parent_pgsteal_pages": [control.shared_pgsteal_pages_delta, treatment.shared_pgsteal_pages_delta],
        "parent_local_max_events": [control.shared_local_max_events_delta, treatment.shared_local_max_events_delta],
    }))
}

fn offset_comparisons(arms: &[ConcurrentArm]) -> (Vec<serde_json::Value>, Vec<serde_json::Value>) {
    let mut comparisons = Vec::new();
    let mut excluded = Vec::new();
    for (round, arms) in rounds_by_index(arms) {
        match offset_comparison(round, &arms) {
            Ok(measurement) => comparisons.push(measurement),
            Err(error) => excluded.push(serde_json::json!({"round": round, "reason": error})),
        }
    }
    (comparisons, excluded)
}

fn offset_comparison(
    round: usize,
    arms: &[&ConcurrentArm],
) -> Result<serde_json::Value, &'static str> {
    let base_arm = arms
        .iter()
        .find(|arm| arm.second_job_offset_ms == Some(0))
        .ok_or("missing simultaneous arm")?;
    let treatment_arm = arms
        .iter()
        .find(|arm| arm.second_job_offset_ms.is_some_and(|offset| offset > 0))
        .ok_or("missing delayed arm")?;
    if base_arm.configured_high_mib != treatment_arm.configured_high_mib {
        return Err("MemoryHigh differs within the round");
    }
    let base = base_arm
        .measurement
        .as_ref()
        .ok_or("no simultaneous measurement")?;
    let treatment = treatment_arm
        .measurement
        .as_ref()
        .ok_or("no delayed measurement")?;
    if !base.eligible() || !treatment.eligible() {
        return Err("incomplete telemetry, overlap or successful exits");
    }
    let base_ms = base
        .successful_makespan_ms
        .filter(|&ms| ms > 0)
        .ok_or("missing or zero simultaneous makespan")?;
    let treatment_ms = treatment
        .successful_makespan_ms
        .ok_or("missing delayed makespan")?;
    let window_ms = base
        .overlap_ms
        .zip(treatment.overlap_ms)
        .map(|(a, b)| a.min(b))
        .ok_or("unconfirmed overlap")?;
    let start = |arm: &ConcurrentMeasurement| {
        arm.jobs
            .iter()
            .flatten()
            .map(|job| job.started_ms)
            .max()
            .ok_or("unconfirmed job start")
    };
    let (base_start, treatment_start) = (start(base)?, start(treatment)?);
    let base_probe = overlap_probe_summary(&base.probe_ticks, base_start, window_ms);
    let treatment_probe = overlap_probe_summary(&treatment.probe_ticks, treatment_start, window_ms);
    if base_probe.samples.min(treatment_probe.samples) < MIN_PROBE_SAMPLES
        || base_probe.p95_ms <= 0.0
    {
        return Err("too few samples in the matched two-job window or nonpositive p95");
    }
    let base_psi = base
        .shared_psi_full_delta_us
        .ok_or("missing simultaneous parent PSI")?;
    let treatment_psi = treatment
        .shared_psi_full_delta_us
        .ok_or("missing delayed parent PSI")?;
    Ok(serde_json::json!({
        "round": round,
        "common_window_ms": window_ms,
        "probe_window_starts_ms": [base_start, treatment_start],
        "probe_samples": [base_probe.samples, treatment_probe.samples],
        "p95_ratio": treatment_probe.p95_ms / base_probe.p95_ms,
        "makespan_ratio": ratio_u64(treatment_ms, base_ms),
        "parent_psi_full_total_ratio": (base_psi > 0).then(|| ratio_u64(treatment_psi, base_psi)),
        "parent_local_max_events": [base.shared_local_max_events_delta, treatment.shared_local_max_events_delta],
    }))
}

fn overlap_probe_summary(
    ticks: &[ProbeTickRecord],
    start: u64,
    window_ms: u64,
) -> GitIoProbeSummary {
    let in_window = ticks
        .iter()
        .filter(|tick| {
            tick.finished_ms.is_some_and(|end| {
                let elapsed = end.saturating_sub(start);
                end >= start && elapsed <= window_ms && elapsed as f64 >= tick.total_ms.ceil()
            })
        })
        .cloned()
        .collect::<Vec<_>>();
    summarize_probe_ticks(&in_window)
}

fn arm_sample(measurement: &ConcurrentMeasurement) -> Result<ArmSample, &'static str> {
    let makespan_ms = measurement
        .successful_makespan_ms
        .ok_or("both copies did not exit 0")?;
    let summary = summarize_probe_ticks(&measurement.probe_ticks);
    if summary.samples < MIN_PROBE_SAMPLES {
        return Err("fewer successful probe samples than the minimum");
    }
    if summary.p95_ms <= 0.0 {
        return Err("probe p95 is not positive");
    }
    if makespan_ms == 0 {
        return Err("successful makespan is zero");
    }
    Ok(ArmSample {
        probes: summary.samples,
        p95_ms: summary.p95_ms,
        makespan_ms,
    })
}

fn ratio_u64(part: u64, whole: u64) -> f64 {
    part as f64 / whole as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::collections::BTreeSet;

    fn cli(extra: &[&str], shared_slice: bool) -> Result<crate::Cli, clap::Error> {
        let mut argv: Vec<String> = [
            "tinycorgi-bench",
            "compare-memory-high",
            "--label",
            "linker",
            "--memory-high-mib",
            "3532",
            "--memory-max-mib",
            "4416",
            "--memory-swap-max-mib",
            "1024",
            "--json-out",
            "unused.json",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        if shared_slice {
            argv.push("--shared-slice".into());
            argv.push("/sys/fs/cgroup/tinycorgi_r2.slice".into());
        }
        argv.extend(extra.iter().map(|value| (*value).to_owned()));
        argv.push("--".into());
        argv.push("/bin/true".into());
        crate::Cli::try_parse_from(argv)
    }

    fn args(extra: &[&str]) -> CompareMemoryHighArgs {
        let cli = cli(extra, true).expect("parse the MemoryHigh comparison CLI");
        let crate::Commands::CompareMemoryHigh(args) = cli.command else {
            panic!("expected the MemoryHigh comparison command")
        };
        args
    }

    fn block_args() -> CompareMemoryHighArgs {
        args(&[
            "--three-way-block",
            "--treatment-high-mib",
            "3900",
            "--repeat",
            "6",
        ])
    }

    fn tick(total_ms: f64) -> ProbeTickRecord {
        ProbeTickRecord {
            total_ms,
            git_ms: total_ms,
            io_ms: 0.0,
            scheduling_ms: 0.0,
            finished_ms: Some(0),
            ok: true,
        }
    }

    fn measurement_with(p95_ms: f64, makespan_ms: u64, samples: usize) -> ConcurrentMeasurement {
        ConcurrentMeasurement {
            jobs: [None, None],
            errors: [None, None],
            ancestor_limits_confirmed: true,
            overlap_ms: Some(1),
            successful_makespan_ms: Some(makespan_ms),
            interrupted: false,
            shared_peak_sampled_current_mib: Some(1),
            shared_peak_sampled_swap_mib: Some(0),
            shared_oom_kill_delta: Some(0),
            shared_max_events_delta: Some(0),
            shared_local_max_events_delta: Some(0),
            shared_local_oom_events_delta: Some(0),
            shared_pgsteal_pages_delta: Some(0),
            shared_psi_full_delta_us: Some(0),
            host_psi_full_delta_us: Some(0),
            phase_trace: None,
            live_controller: None,
            cleanup_watchdog_error: None,
            probe_ticks: vec![tick(p95_ms); samples],
            probe_error: None,
        }
    }

    fn measurement(p95_ms: f64, makespan_ms: u64) -> ConcurrentMeasurement {
        measurement_with(p95_ms, makespan_ms, MIN_PROBE_SAMPLES)
    }

    fn measured(round: usize, position: usize, planned: PlannedArm) -> ConcurrentArm {
        let label = planned.label.expect("block arms carry a label");
        let (p95_ms, makespan_ms) = match label {
            BlockArm::Control => (100.0, 1000),
            BlockArm::Treatment => (50.0, 800),
            BlockArm::Max => (25.0, 400),
        };
        ConcurrentArm {
            round,
            position,
            arm: Some(label),
            live_treatment: None,
            second_job_offset_ms: planned.offset_ms,
            configured_high_mib: planned.high_mib,
            pre_run: PreRunPressure {
                settled_cleanly: true,
                ..PreRunPressure::default()
            },
            error: None,
            measurement: Some(measurement(p95_ms, makespan_ms)),
        }
    }

    #[test]
    fn three_way_block_requires_a_shared_slice_and_a_finite_treatment() {
        let flag = [
            "--three-way-block",
            "--treatment-high-mib",
            "3900",
            "--repeat",
            "6",
        ];
        assert!(cli(&flag, false).is_err(), "a block needs the shared slice");
        assert!(
            cli(&["--three-way-block", "--repeat", "6"], true).is_err(),
            "a block needs a finite treatment threshold"
        );
        assert!(cli(&flag, true).is_ok());
    }

    #[test]
    fn block_reference_requires_a_multiple_of_six_rounds() {
        let unbalanced = args(&[
            "--three-way-block",
            "--treatment-high-mib",
            "3900",
            "--repeat",
            "4",
        ]);
        let error = super::super::validate(&unbalanced).expect_err("reject an unbalanced block");
        assert!(
            error.to_string().contains("multiple of six"),
            "unexpected error: {error}"
        );
        super::super::validate(&block_args()).expect("accept six balanced rounds");
        super::super::validate(&args(&[])).expect("keep the two-arm comparison valid");
    }

    #[test]
    fn finite_treatment_must_stay_between_control_and_max() {
        let error = super::super::validate(&args(&["--treatment-high-mib", "4416"]))
            .expect_err("reject a treatment at MemoryMax");
        assert!(
            error.to_string().contains("below MemoryMax"),
            "unexpected error: {error}"
        );
        super::super::validate(&args(&["--treatment-high-mib", "3900"]))
            .expect("accept the finite treatment");
    }

    #[test]
    fn pair_mode_keeps_the_alternating_order_without_block_labels() {
        let pair = args(&[]);
        assert!(!pair.three_way_block);
        let first = plan_round(&pair, 1);
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].high_mib, Some(3532));
        assert_eq!(first[0].label, None);
        assert_eq!(
            first[1].high_mib, None,
            "an unset treatment stays unlimited"
        );
        assert_eq!(first[1].label, None);
        let second = plan_round(&pair, 2);
        assert_eq!(second[0].high_mib, None);
        assert_eq!(second[0].label, None);
        assert_eq!(second[1].high_mib, Some(3532));

        let finite = plan_round(&args(&["--treatment-high-mib", "3900"]), 1);
        assert_eq!(finite[1].high_mib, Some(3900));
        assert_eq!(finite[1].label, None);
    }

    #[test]
    fn block_mode_cycles_the_six_balanced_orders() {
        let args = block_args();
        let rounds: Vec<Vec<Option<u64>>> = (1..=BLOCK_ORDERS.len())
            .map(|round| {
                plan_round(&args, round)
                    .into_iter()
                    .map(|planned| planned.high_mib)
                    .collect()
            })
            .collect();
        let expected: Vec<Vec<Option<u64>>> = BLOCK_ORDERS
            .iter()
            .map(|order| order.iter().map(|arm| arm.high_mib(&args)).collect())
            .collect();
        assert_eq!(rounds, expected);
        assert_eq!(rounds[0], [Some(3532), Some(3900), None]);
        assert_eq!(
            plan_round(&args, 1)
                .into_iter()
                .map(|planned| planned.label)
                .collect::<Vec<_>>(),
            [
                Some(BlockArm::Control),
                Some(BlockArm::Treatment),
                Some(BlockArm::Max)
            ]
        );
        assert_eq!(
            plan_round(&args, BLOCK_ORDERS.len() + 1),
            plan_round(&args, 1),
            "the orders repeat after one balanced cycle"
        );
    }

    #[test]
    fn block_orders_balance_positions_and_successors() {
        let distinct = BLOCK_ORDERS
            .iter()
            .map(|order| order.map(BlockArm::label).to_vec())
            .collect::<BTreeSet<Vec<&'static str>>>();
        assert_eq!(distinct.len(), BLOCK_ORDERS.len());
        for position in 0..BlockArm::ALL.len() {
            for arm in BlockArm::ALL {
                assert_eq!(
                    BLOCK_ORDERS
                        .iter()
                        .filter(|order| order[position] == arm)
                        .count(),
                    2,
                    "position {position} arm {}",
                    arm.label()
                );
            }
        }
        for first in BlockArm::ALL {
            for second in BlockArm::ALL {
                if first == second {
                    continue;
                }
                let pair = [first.label(), second.label()];
                let successors = BLOCK_ORDERS
                    .iter()
                    .filter(|order| {
                        order
                            .windows(2)
                            .any(|window| [window[0].label(), window[1].label()] == pair)
                    })
                    .count();
                assert_eq!(successors, 2, "successor pair {pair:?}");
            }
        }
    }

    #[test]
    fn block_arm_labels_match_their_serialized_names() {
        for arm in BlockArm::ALL {
            assert_eq!(
                serde_json::to_value(arm).expect("serialize a block arm"),
                serde_json::Value::String(arm.label().into())
            );
        }
    }

    #[test]
    fn overlap_window_excludes_single_job_prefix_tail_and_boundary_crossers() {
        let tick = |end, duration| ProbeTickRecord {
            total_ms: duration,
            git_ms: duration,
            io_ms: 0.0,
            scheduling_ms: 0.0,
            finished_ms: Some(end),
            ok: true,
        };
        let ticks = [
            tick(900, 100.0),
            tick(1005, 75.0),
            tick(1200, 10.0),
            tick(1500, 20.0),
            tick(1501, 100.0),
        ];
        let result = overlap_probe_summary(&ticks, 1000, 500);
        assert_eq!(result.samples, 2);
        assert!((result.p95_ms - 20.0).abs() < f64::EPSILON);
    }

    #[test]
    fn arm_labels_appear_only_in_block_reports() {
        let pair_arm = ConcurrentArm {
            round: 1,
            position: 1,
            arm: None,
            live_treatment: None,
            second_job_offset_ms: None,
            configured_high_mib: Some(3532),
            pre_run: PreRunPressure::default(),
            error: None,
            measurement: None,
        };
        let record = serde_json::to_value(&pair_arm).expect("serialize a pair arm");
        assert!(
            record.get("arm").is_none(),
            "the pair report keeps its schema: {record}"
        );
        assert_eq!(record["configured_high_mib"], 3532);

        let block_arm = measured(
            1,
            1,
            PlannedArm {
                label: Some(BlockArm::Max),
                high_mib: None,
                offset_ms: None,
                live: false,
            },
        );
        let record = serde_json::to_value(&block_arm).expect("serialize a block arm");
        assert_eq!(record["arm"], "max");
        assert_eq!(record["configured_high_mib"], serde_json::Value::Null);
        assert!(
            record.get("live_treatment").is_none(),
            "a static arm carries no live treatment: {record}"
        );
    }

    #[test]
    fn live_treatment_alternates_against_the_same_static_high() {
        let live = args(&[
            "--live-controller",
            "soft-limit",
            "--live-pulse-ms",
            "100",
            "--live-reserve-mib",
            "128",
            "--live-max-step-mib",
            "32",
            "--live-freeze-ms",
            "20",
            "--repeat",
            "2",
        ]);
        let first = plan_round(&live, 1);
        let second = plan_round(&live, 2);
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].high_mib, Some(3532));
        assert_eq!(
            first[1].high_mib,
            Some(3532),
            "both arms keep the static high"
        );
        assert!(!first[0].live);
        assert!(first[1].live, "the contrast position runs the treatment");
        assert!(second[0].live, "the order alternates per round");
        assert!(!second[1].live);
        assert!(
            plan_round(&args(&[]), 1).iter().all(|arm| !arm.live),
            "the default comparison stays static"
        );
    }

    #[test]
    fn live_controller_rejects_settings_it_could_not_act_with() {
        let base = [
            "--live-controller",
            "freeze",
            "--live-reserve-mib",
            "1000",
            "--repeat",
            "2",
        ];
        let error = super::super::validate(&args(&base))
            .expect_err("reject a reserve without room below MemoryMax");
        assert!(
            error.to_string().contains("live reserve"),
            "unexpected error: {error}"
        );
        let slow_freeze = [
            "--live-controller",
            "freeze",
            "--live-pulse-ms",
            "10",
            "--live-freeze-ms",
            "20",
            "--repeat",
            "2",
        ];
        let error = super::super::validate(&args(&slow_freeze))
            .expect_err("reject a freeze that outlasts its pulse");
        assert!(
            error.to_string().contains("outlast its pulse"),
            "unexpected error: {error}"
        );
        let small_step = [
            "--live-controller",
            "reclaim",
            "--live-max-step-mib",
            "8",
            "--repeat",
            "2",
        ];
        let error = super::super::validate(&args(&small_step))
            .expect_err("reject a step too small to act on");
        assert!(
            error.to_string().contains("at least 16 MiB"),
            "unexpected error: {error}"
        );
        super::super::validate(&args(&["--live-controller", "soft-limit", "--repeat", "2"]))
            .expect("accept the default live settings");
    }

    #[test]
    fn block_report_keeps_order_and_coverage_apart_from_paired_ratios() {
        let args = block_args();
        let arms = (1..=BLOCK_ORDERS.len())
            .flat_map(|round| {
                plan_round(&args, round)
                    .into_iter()
                    .enumerate()
                    .map(|(index, planned)| measured(round, index + 1, planned))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let report = block_report(&args, &arms);
        assert_eq!(report.comparisons.len(), BLOCK_ORDERS.len());
        assert!(report.coverage.excluded_rounds.is_empty());
        assert!(report.coverage.all_orders_measured);
        assert!(report.coverage.complete(args.repeat.get()));
        for comparison in &report.comparisons {
            assert_eq!(comparison.order.len(), BlockArm::ALL.len());
            assert_eq!(comparison.order_position.len(), BlockArm::ALL.len());
            assert!((comparison.treatment_p95_ratio - 0.5).abs() < 1e-9);
            assert!((comparison.max_p95_ratio - 0.25).abs() < 1e-9);
            assert!((comparison.treatment_makespan_ratio - 0.8).abs() < 1e-9);
            assert!((comparison.max_makespan_ratio - 0.4).abs() < 1e-9);
            assert_eq!(comparison.control_makespan_ms, 1000);
            assert_eq!(comparison.max_makespan_ms, 400);
            assert_eq!(
                comparison.probe_samples[BlockArm::Control.label()],
                MIN_PROBE_SAMPLES
            );
        }
    }

    #[test]
    fn block_report_excludes_incomplete_rounds_from_paired_ratios() {
        let args = block_args();
        let mut arms = Vec::new();
        for round in 1..=2 {
            for (index, planned) in plan_round(&args, round).into_iter().enumerate() {
                let mut arm = measured(round, index + 1, planned);
                match (round, arm.arm) {
                    (1, Some(BlockArm::Treatment)) => {
                        arm.measurement = Some(measurement_with(50.0, 800, MIN_PROBE_SAMPLES - 1));
                    }
                    (2, Some(BlockArm::Max)) => {
                        arm.measurement = None;
                        arm.error = Some("probe harness stopped".into());
                    }
                    _ => {}
                }
                arms.push(arm);
            }
        }
        // A stopped run can leave the block short of its last arm.
        for (index, planned) in plan_round(&args, 3).into_iter().take(2).enumerate() {
            arms.push(measured(3, index + 1, planned));
        }
        let report = block_report(&args, &arms);
        assert!(
            report.comparisons.is_empty(),
            "no ratio from incomplete rounds"
        );
        assert_eq!(report.coverage.attempted_rounds, [1, 2, 3]);
        assert_eq!(
            report.coverage.covered_rounds,
            [1],
            "a truncated block is not a covered round"
        );
        assert_eq!(report.coverage.eligible_rounds, Vec::<usize>::new());
        assert!(!report.coverage.all_orders_measured);
        assert!(!report.coverage.complete(3));
        let reasons = report
            .coverage
            .excluded_rounds
            .iter()
            .flat_map(|excluded| excluded.reasons.iter().map(String::as_str))
            .collect::<Vec<_>>();
        assert!(
            reasons
                .iter()
                .any(|reason| reason.starts_with("treatment: fewer successful probe samples")),
            "reasons: {reasons:?}"
        );
        assert!(
            reasons
                .iter()
                .any(|reason| reason == &"max: probe harness stopped"),
            "reasons: {reasons:?}"
        );
        assert!(
            reasons
                .iter()
                .any(|reason| reason.ends_with(": arm not recorded")),
            "reasons: {reasons:?}"
        );
    }
}
