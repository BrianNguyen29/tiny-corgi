//! Compare the Linux soft memory threshold with identical hard and swap limits.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use clap::{Args, ValueEnum};
use serde::Serialize;
use tinycorgi_core::platform::{
    ContainedChild, ContainmentSpec, ExitStatusSummary, PlatformBackend, PlatformError,
    PreparedCommand, StdioPolicy, current_backend,
};
use tinycorgi_protocol::{CapabilityLevel, ContainmentHandle, LeaseId};
use tokio::signal::unix::{SignalKind, signal};

use super::probe::{GitIoProbeEnv, ProbeTickRecord};
use super::telemetry::{
    PreRunPressure, ScopeMemoryLimits, WorkerCgroupStats, psi_total, sample_scope,
    wait_for_clean_settle,
};
use super::{ExperimentMode, FIXTURE_ENV, scenario};
use crate::WorkloadId;
use live::{LiveTreatment, MIN_STEP_MIB};

mod concurrent;
mod live;

#[derive(Debug, Args)]
pub(crate) struct CompareMemoryHighArgs {
    /// Label identifying the linker or database workload and fixture revision.
    #[arg(long)]
    label: String,
    /// Current finite `MemoryHigh`, in MiB.
    #[arg(long)]
    memory_high_mib: NonZeroU64,
    /// Higher finite treatment threshold for two-job comparisons. Defaults to unlimited.
    #[arg(long, requires = "shared_slice")]
    treatment_high_mib: Option<NonZeroU64>,
    /// Compare control, finite treatment and `max` in one block across the six balanced orders;
    /// `--repeat` must then be a multiple of six.
    #[arg(long, requires_all = ["shared_slice", "treatment_high_mib"])]
    three_way_block: bool,
    /// Compare simultaneous release against delaying the second job by this many milliseconds.
    /// Both arms use the same finite `--memory-high-mib` and all other limits.
    #[arg(long, requires = "shared_slice", conflicts_with_all = ["three_way_block", "treatment_high_mib"])]
    compare_offset_ms: Option<NonZeroU64>,
    /// Shared hard limit, in MiB.
    #[arg(long)]
    memory_max_mib: NonZeroU64,
    /// Shared swap limit, in MiB. Use 0 to disable scope swap.
    #[arg(long)]
    memory_swap_max_mib: u64,
    /// Paired rounds (A/B and B/A alternate); block rounds need a multiple of six.
    #[arg(long, default_value = "4")]
    repeat: std::num::NonZeroUsize,
    /// Time budget for each workload, in seconds.
    #[arg(long, default_value = "120")]
    timeout_secs: NonZeroU64,
    /// Maximum wait for host PSI and swap to settle before each arm.
    #[arg(long, default_value = "40")]
    settle_secs: NonZeroU64,
    /// A new file for the report. Workload output uses the caller's streams.
    #[arg(long)]
    json_out: PathBuf,
    /// Use one of the built-in W1 fixtures at reference memory and timing scale.
    #[arg(long, value_enum, requires = "workers", conflicts_with = "command")]
    w1_fixture: Option<W1Fixture>,
    /// Fixed number of workers in both arms of a built-in fixture.
    #[arg(long, requires = "w1_fixture")]
    workers: Option<NonZeroU32>,
    /// Run two copies per arm under this preconfigured, finite cgroup v2 slice.
    #[arg(long)]
    shared_slice: Option<PathBuf>,
    /// Exercise shared-slice setup and cleanup on a busy host without scoring the result.
    #[arg(long, requires = "shared_slice")]
    shared_slice_smoke: bool,
    /// Opt-in live-memory treatment on the scopes owned by the treatment arm.
    #[arg(long, value_enum, requires = "shared_slice", conflicts_with_all = ["three_way_block", "compare_offset_ms", "treatment_high_mib"])]
    live_controller: Option<LiveTreatment>,
    /// Milliseconds between live controller pulses.
    #[arg(long, requires = "live_controller", default_value = "250")]
    live_pulse_ms: NonZeroU64,
    /// Reserve below the binding ancestor hard cap, in MiB.
    #[arg(long, requires = "live_controller", default_value = "256")]
    live_reserve_mib: NonZeroU64,
    /// Maximum MiB for one upward soft-limit raise or reclaim request.
    #[arg(long, requires = "live_controller", default_value = "64")]
    live_max_step_mib: NonZeroU64,
    /// Maximum freeze duration per pulse, in milliseconds.
    #[arg(long, requires = "live_controller", default_value = "50")]
    live_freeze_ms: NonZeroU64,
    /// Executable and exact argv, passed unchanged to both arms in the current directory.
    #[arg(last = true, required_unless_present = "w1_fixture", num_args = 1..)]
    command: Vec<String>,
}

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum W1Fixture {
    Linker,
    IntegrationDb,
}

#[derive(Debug, Serialize)]
struct ArmRecord {
    round: usize,
    position: usize,
    configured_high_mib: Option<u64>,
    pre_run: PreRunPressure,
    #[serde(flatten)]
    result: Option<Measurement>,
}

#[derive(Debug, Serialize)]
struct Measurement {
    #[serde(flatten)]
    job: JobMeasurement,
    host_psi_some_delta_us: Option<u64>,
    host_psi_full_delta_us: Option<u64>,
    probe_ticks: Vec<ProbeTickRecord>,
}

#[derive(Debug, Serialize)]
struct JobMeasurement {
    applied_limits: ScopeMemoryLimits,
    ancestor_limits: BTreeMap<PathBuf, ScopeMemoryLimits>,
    setup_ms: u64,
    elapsed_ms: u64,
    successful_makespan_ms: Option<u64>,
    termination: &'static str,
    exit_code: Option<i32>,
    signal: Option<i32>,
    scope: WorkerCgroupStats,
    cleanup_error: Option<String>,
    wait_error: Option<String>,
    applied_cpu_weight: Option<u32>,
    started_ms: u64,
    exited_ms: u64,
}

impl Measurement {
    fn has_required_telemetry(&self) -> bool {
        self.job.has_required_telemetry()
            && self.host_psi_full_delta_us.is_some()
            && self.probe_ticks.iter().any(|tick| tick.ok)
    }
}

impl JobMeasurement {
    fn has_required_telemetry(&self) -> bool {
        self.termination != "interrupted"
            && self.cleanup_error.is_none()
            && self.wait_error.is_none()
            && self.scope.high_events.is_some()
            && self.scope.oom_kill_events.is_some()
            && self.scope.observation.psi_full_total_us.is_some()
    }
}

pub(crate) async fn run(args: &CompareMemoryHighArgs) -> anyhow::Result<()> {
    validate(args)?;
    let cmd = prepare_command(args)?;
    let backend = current_backend();
    ensure!(
        backend.probe_capabilities().await.level == CapabilityLevel::L3Contain,
        "the A/B comparison requires Linux L3 scope containment"
    );
    if let Some(slice) = &args.shared_slice {
        return concurrent::run(args, &cmd, backend.as_ref(), slice).await;
    }
    let host = backend.sample_host_pressure().await?;
    let output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&args.json_out)
        .with_context(|| format!("create {}", args.json_out.display()))?;
    let probe = Arc::new(GitIoProbeEnv::create()?);
    let (arms, error) = measure_pairs(args, &cmd, backend.as_ref(), &probe).await?;
    let (pairs, remainder) = arms.as_chunks::<2>();
    let complete = error.is_none()
        && remainder.is_empty()
        && pairs.len() == args.repeat.get()
        && pairs.iter().all(|pair| confirmed_pair(pair, args));
    serde_json::to_writer_pretty(
        output,
        &serde_json::json!({
            "schema_version": 1,
            "label": args.label,
            "cwd": cmd.cwd,
            "program": cmd.program,
            "args": cmd.args,
            "w1_fixture": args.w1_fixture,
            "fixture_parameters": cmd.env_overrides.get(FIXTURE_ENV).and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok()),
            "workers": args.workers,
            "cpu_weight": 50,
            "host_memory_mib": host.mem_total_mb,
            "host_logical_cores": host.logical_cores,
            "configured_memory_max_mib": args.memory_max_mib,
            "configured_memory_swap_max_mib": args.memory_swap_max_mib,
            "requested_pairs": args.repeat,
            "comparison_complete": complete,
            "error": error,
            "arms": arms,
        }),
    )?;
    if let Some(error) = error {
        anyhow::bail!(error);
    }
    Ok(())
}

/// Rejects configurations that cannot be measured as a `MemoryHigh` comparison.
fn validate(args: &CompareMemoryHighArgs) -> anyhow::Result<()> {
    ensure!(
        args.memory_high_mib < args.memory_max_mib,
        "MemoryHigh must be below MemoryMax"
    );
    ensure!(
        args.treatment_high_mib
            .is_none_or(|high| args.memory_high_mib < high && high < args.memory_max_mib),
        "treatment MemoryHigh must be above control MemoryHigh and below MemoryMax"
    );
    ensure!(
        args.memory_max_mib.get().max(args.memory_swap_max_mib) <= u64::MAX / (1024 * 1024),
        "limits exceed the Linux byte range"
    );
    ensure!(
        !args.three_way_block
            || args
                .repeat
                .get()
                .is_multiple_of(concurrent::BLOCK_ORDERS.len()),
        "the three-way block comparison requires --repeat as a multiple of six"
    );
    if let Some(offset) = args.compare_offset_ms {
        ensure!(
            Duration::from_millis(offset.get()) < Duration::from_secs(args.timeout_secs.get()),
            "second-job offset must be shorter than the command timeout"
        );
    }
    validate_live(args)
}

fn validate_live(args: &CompareMemoryHighArgs) -> anyhow::Result<()> {
    if args.live_controller.is_none() {
        return Ok(());
    }
    ensure!(
        args.shared_slice.is_some(),
        "--live-controller only runs in the shared-slice comparison"
    );
    ensure!(
        args.live_max_step_mib.get() >= MIN_STEP_MIB,
        "the live step must be at least {MIN_STEP_MIB} MiB"
    );
    ensure!(
        args.live_max_step_mib <= args.memory_max_mib,
        "the live step must not exceed the job hard cap"
    );
    ensure!(
        args.memory_high_mib
            .get()
            .saturating_add(args.live_reserve_mib.get())
            < args.memory_max_mib.get(),
        "the live reserve must leave room above MemoryHigh and below MemoryMax"
    );
    ensure!(
        args.live_freeze_ms.get() <= args.live_pulse_ms.get(),
        "a bounded freeze must not outlast its pulse interval"
    );
    ensure!(
        args.live_freeze_ms.get() <= 250,
        "the freeze request must be at most 250 ms"
    );
    ensure!(
        Duration::from_millis(args.live_pulse_ms.get())
            < Duration::from_secs(args.timeout_secs.get()),
        "the live pulse interval must be shorter than the command timeout"
    );
    Ok(())
}

fn prepare_command(args: &CompareMemoryHighArgs) -> anyhow::Result<PreparedCommand> {
    let mut cmd = PreparedCommand {
        program: PathBuf::new(),
        args: Vec::new(),
        cwd: std::env::current_dir()?,
        env_overrides: BTreeMap::new(),
        stdio: StdioPolicy::Inherit,
    };
    if let (Some(fixture), Some(workers)) = (args.w1_fixture, args.workers) {
        ensure!(
            workers.get() <= 32,
            "built-in fixtures support at most 32 workers"
        );
        let id = match fixture {
            W1Fixture::Linker => "linker",
            W1Fixture::IntegrationDb => "integration-db",
        };
        let job = scenario::jobs_with_time_divisor(
            WorkloadId::W1Light,
            ExperimentMode::Reference,
            1,
            workers.get(),
            1,
        )
        .into_iter()
        .find(|job| job.id == id)
        .context("W1 fixture missing")?;
        cmd.program = std::env::current_exe()?;
        cmd.args = vec![
            "worker".into(),
            "--runner".into(),
            "cargo".into(),
            "--default-workers".into(),
            workers.to_string(),
            "--".into(),
            "-j".into(),
            workers.to_string(),
        ];
        cmd.env_overrides
            .insert(FIXTURE_ENV.into(), serde_json::to_string(&job.fixture)?);
    } else {
        let (program, workload_args) = args
            .command
            .split_first()
            .context("expected a workload command")?;
        cmd.program = PathBuf::from(program);
        cmd.args = workload_args.to_vec();
    }
    Ok(cmd)
}

async fn measure_pairs(
    args: &CompareMemoryHighArgs,
    cmd: &PreparedCommand,
    backend: &dyn PlatformBackend,
    probe: &Arc<GitIoProbeEnv>,
) -> anyhow::Result<(Vec<ArmRecord>, Option<String>)> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut arms = Vec::new();
    let mut error = None;
    'rounds: for round in 1..=args.repeat.get() {
        let finite = Some(args.memory_high_mib.get());
        let order = if round % 2 == 1 {
            [finite, None]
        } else {
            [None, finite]
        };
        for (index, high) in order.into_iter().enumerate() {
            let pre_run = tokio::select! {
                result = wait_for_clean_settle(backend, Duration::from_secs(args.settle_secs.get()), true) => result,
                _ = interrupt.recv() => break 'rounds,
                _ = terminate.recv() => break 'rounds,
            };
            eprintln!(
                "[MemoryHigh A/B] round {round} high={high:?} MiB settled={}",
                pre_run.settled_cleanly
            );
            let mut arm = ArmRecord {
                round,
                position: index + 1,
                configured_high_mib: high,
                pre_run,
                result: None,
            };
            if arm.pre_run.settled_cleanly {
                let spec = ContainmentSpec {
                    lease_id: LeaseId::try_new(format!(
                        "tc_high_ab_{}_{}_{}",
                        std::process::id(),
                        round,
                        index
                    ))?,
                    memory_high_mb: high,
                    memory_max_mb: Some(args.memory_max_mib.get()),
                    memory_swap_max_mb: Some(args.memory_swap_max_mib),
                    cpu_weight: 50,
                };
                let cancelled = async {
                    tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
                };
                let measurement = measure(
                    backend,
                    cmd.clone(),
                    spec,
                    probe,
                    Duration::from_secs(args.timeout_secs.get()),
                    cancelled,
                )
                .await;
                match measurement {
                    Ok(result) => arm.result = Some(result),
                    Err(cause) => error = Some(format!("{cause:#}")),
                }
            }
            if let Some(result) = &arm.result {
                eprintln!(
                    "[MemoryHigh A/B] round {round} high={high:?} MiB {} after {} ms",
                    result.job.termination, result.job.elapsed_ms
                );
                if let Some(failure) = result
                    .job
                    .cleanup_error
                    .as_ref()
                    .or(result.job.wait_error.as_ref())
                {
                    error = Some(failure.clone());
                }
            }
            let stop = arm
                .result
                .as_ref()
                .is_some_and(|result| result.job.termination == "interrupted");
            arms.push(arm);
            if stop || error.is_some() {
                break 'rounds;
            }
        }
    }
    Ok((arms, error))
}

fn confirmed_pair(pair: &[ArmRecord; 2], args: &CompareMemoryHighArgs) -> bool {
    let (Some(first), Some(second)) = (&pair[0].result, &pair[1].result) else {
        return false;
    };
    let bytes = |mib| mib * (1024u64 * 1024);
    let hard = bytes(args.memory_max_mib.get());
    let swap = bytes(args.memory_swap_max_mib);
    !first.job.ancestor_limits.is_empty()
        && first.job.ancestor_limits == second.job.ancestor_limits
        && first
            .job
            .ancestor_limits
            .values()
            .all(|limits| ancestor_allows_limits(limits, hard, swap))
        && pair.iter().all(|arm| {
            let high = arm
                .configured_high_mib
                .map_or_else(|| "max".to_string(), |mib| bytes(mib).to_string());
            arm.result.as_ref().is_some_and(|result| {
                let limits = &result.job.applied_limits;
                result.has_required_telemetry()
                    && limits.high.as_deref() == Some(high.as_str())
                    && parse_limit(limits.max.as_deref()) == Some(hard)
                    && parse_limit(limits.swap_max.as_deref()) == Some(swap)
            })
        })
}

fn parse_limit(value: Option<&str>) -> Option<u64> {
    match value? {
        "max" => Some(u64::MAX),
        bytes => bytes.parse().ok(),
    }
}

fn ancestor_allows_limits(limits: &ScopeMemoryLimits, hard_bytes: u64, swap_bytes: u64) -> bool {
    [
        (limits.high.as_deref(), hard_bytes),
        (limits.max.as_deref(), hard_bytes),
        (limits.swap_max.as_deref(), swap_bytes),
    ]
    .into_iter()
    .all(|(value, minimum)| parse_limit(value).is_some_and(|limit| limit >= minimum))
}

async fn measure(
    backend: &dyn PlatformBackend,
    cmd: PreparedCommand,
    spec: ContainmentSpec,
    probe: &Arc<GitIoProbeEnv>,
    limit: Duration,
    cancelled: impl Future<Output = ()>,
) -> anyhow::Result<Measurement> {
    let host_before = fs::read_to_string("/proc/pressure/memory").ok();
    let stop = Arc::new(AtomicBool::new(false));
    let probe_task = probe.spawn_probe(Duration::from_secs(1), Arc::clone(&stop));
    let job = measure_job(backend, cmd, spec, limit, Instant::now(), cancelled, |_| {}).await;
    let host_after = fs::read_to_string("/proc/pressure/memory").ok();
    stop.store(true, Ordering::Relaxed);
    let probe_ticks = probe_task.await?;
    Ok(Measurement {
        job: job?,
        host_psi_some_delta_us: psi_delta(host_before.as_deref(), host_after.as_deref(), "some"),
        host_psi_full_delta_us: psi_delta(host_before.as_deref(), host_after.as_deref(), "full"),
        probe_ticks,
    })
}

async fn measure_job(
    backend: &dyn PlatformBackend,
    cmd: PreparedCommand,
    spec: ContainmentSpec,
    limit: Duration,
    release: Instant,
    cancelled: impl Future<Output = ()>,
    scope_ready: impl FnOnce(&Path),
) -> anyhow::Result<JobMeasurement> {
    let setup_start = Instant::now();
    let mut child = backend.spawn_contained(cmd, spec).await?;
    let start = Instant::now();
    let setup_ms = millis(setup_start.elapsed());
    let handle = child.handle().clone();
    let ContainmentHandle::SystemdScope { cgroup_path, .. } = &handle else {
        backend.terminate_handle(&handle, Duration::ZERO).await?;
        anyhow::bail!("workload did not start in a systemd scope");
    };
    let scope_path = Path::new(cgroup_path);
    let applied_limits = ScopeMemoryLimits::read(scope_path);
    let applied_cpu_weight = fs::read_to_string(scope_path.join("cpu.weight"))
        .ok()
        .and_then(|raw| raw.trim().parse().ok());
    let ancestor_limits = scope_path
        .ancestors()
        .skip(1)
        .take_while(|path| {
            path.starts_with("/sys/fs/cgroup") && *path != Path::new("/sys/fs/cgroup")
        })
        .map(|path| (path.to_path_buf(), ScopeMemoryLimits::read(path)))
        .collect();
    scope_ready(scope_path);
    let mut scope = WorkerCgroupStats::default();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let outcome = {
        let wait = child.wait_for_exit();
        tokio::pin!(wait, cancelled);
        let deadline = tokio::time::sleep_until(tokio::time::Instant::from_std(start + limit));
        tokio::pin!(deadline);
        loop {
            if let Some(sample) = sample_scope(scope_path) {
                scope.merge(&sample);
            }
            tokio::select! {
                status = &mut wait => break ("exited", Some(status)),
                () = &mut deadline => break ("timeout", None),
                () = &mut cancelled => break ("interrupted", None),
                _ = tick.tick() => {},
            }
        }
    };
    let (termination, exit) = outcome;
    let exited = Instant::now();
    let elapsed_ms = millis(exited.duration_since(start));
    if let Some(sample) = sample_scope(scope_path) {
        scope.merge(&sample);
    }
    let (exit, cleanup_error, wait_error) = finish_job(backend, child, exit, &mut scope).await;
    let exit_code = exit.as_ref().and_then(|status| status.exit_code);
    Ok(JobMeasurement {
        applied_limits,
        ancestor_limits,
        setup_ms,
        elapsed_ms,
        successful_makespan_ms: (termination == "exited" && exit_code == Some(0))
            .then_some(elapsed_ms),
        termination,
        exit_code,
        signal: exit.and_then(|status| status.signal),
        scope,
        cleanup_error,
        wait_error,
        applied_cpu_weight,
        started_ms: millis(start.duration_since(release)),
        exited_ms: millis(exited.duration_since(release)),
    })
}

async fn finish_job(
    backend: &dyn PlatformBackend,
    mut child: ContainedChild,
    exit: Option<Result<ExitStatus, PlatformError>>,
    scope: &mut WorkerCgroupStats,
) -> (Option<ExitStatusSummary>, Option<String>, Option<String>) {
    let handle = child.handle();
    // A successful root can leave descendants. Retry reclamation before accepting the arm.
    let cleanup_error = match backend.terminate_handle(handle, Duration::ZERO).await {
        Ok(()) => None,
        Err(first) => backend
            .terminate_handle(handle, Duration::ZERO)
            .await
            .err()
            .map(|last| format!("reap {handle:?}: {first}; retry: {last}")),
    };
    let exit = match exit {
        Some(Ok(status)) => Ok(status),
        Some(Err(_)) | None => tokio::time::timeout(Duration::from_secs(3), child.wait_for_exit())
            .await
            .context("wait for root after reclaim")
            .and_then(|result| result.context("read workload exit status")),
    };
    let (summary, stats, wait_error) = match exit {
        Ok(status) => {
            let (summary, collected) = child.finish(status).await;
            (Some(summary), collected, None)
        }
        Err(error) => (None, child.stats(), Some(format!("{error:#}"))),
    };
    scope.peak_mb = scope.peak_mb.max(stats.peak_mb);
    scope.high_events = scope
        .high_events
        .max((stats.cgroup_memory_high_events > 0).then_some(stats.cgroup_memory_high_events));
    scope.oom_kill_events = scope
        .oom_kill_events
        .max((stats.cgroup_oom_kills > 0).then_some(stats.cgroup_oom_kills));
    (summary, cleanup_error, wait_error)
}

fn psi_delta(before: Option<&str>, after: Option<&str>, category: &str) -> Option<u64> {
    let before = psi_total(before?, category)?;
    psi_total(after?, category)?.checked_sub(before)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_fixture_preserves_full_linker_work_and_explicit_workers() {
        use clap::Parser;
        let cli = crate::Cli::try_parse_from([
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
            "--w1-fixture",
            "linker",
            "--workers",
            "4",
        ])
        .expect("parse reference comparison CLI");
        let crate::Commands::CompareMemoryHigh(args) = cli.command else {
            panic!("expected A/B command")
        };
        let cmd = prepare_command(&args).expect("construct the W1 command");
        assert_eq!(cmd.args[cmd.args.len() - 2..], ["-j", "4"]);
        let fixture: serde_json::Value =
            serde_json::from_str(&cmd.env_overrides[FIXTURE_ENV]).expect("decode fixture");
        assert_eq!(fixture["peak_mb"], 3800);
        assert_eq!(fixture["peak_ms"], 18000);
        assert!(
            crate::Cli::try_parse_from(
                std::iter::once("tinycorgi-bench").chain(cmd.args.iter().map(String::as_str))
            )
            .is_ok()
        );
    }

    #[test]
    fn requires_readable_ancestor_limits_that_do_not_override_the_experiment() {
        let mut limits = ScopeMemoryLimits {
            high: Some("max".into()),
            max: Some("100".into()),
            swap_max: Some("0".into()),
        };
        assert!(ancestor_allows_limits(&limits, 100, 0));
        assert!(!ancestor_allows_limits(&limits, 101, 0));
        assert!(!ancestor_allows_limits(&limits, 100, 1));
        limits.high = Some("50".into());
        assert!(!ancestor_allows_limits(&limits, 100, 0));
        limits.high = None;
        assert!(!ancestor_allows_limits(&limits, 100, 0));
    }
}
