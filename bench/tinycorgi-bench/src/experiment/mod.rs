//! Phased `W1`–`W3` G0 verification experiment harness with real Git+I/O probe,
//! Latin-square baseline rotation, PSI/swap washout, and Step 2 scheduler telemetry.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::{Args, ValueEnum};
use serde::Serialize;
use tinycorgi_core::platform::{PlatformBackend, current_backend};
use tinycorgi_core::scheduler::HostPressureSample;
use tinycorgi_protocol::{HostConfig, PlatformCapabilities, UnavailablePolicy};
use tokio::process::Command;

use crate::{
    BENCH_HOST_CONFIG_TOML, Baseline, BenchHarness, CellSummary, CriterionOutcome, G0_WORKLOADS,
    GateInputs, IdleBaseline, IterationMetrics, LeaseEvidence, SuiteFilter, WorkloadId,
    create_runner_wrappers, evaluate_gate_g0, probe_lease_grant, resolve_tinycorgi_bin,
    start_bench_daemon, stop_bench_daemon, summarize_cell, wait_with_timeout, workload_command,
};

pub(crate) mod admission;
pub(crate) mod memory_high;
pub(crate) mod mixed;
pub(crate) mod presets;
mod probe;
mod scenario;
mod telemetry;

use probe::{GitIoProbeEnv, PROBE_REPO_FILE_COUNT, summarize_probe_ticks};
pub(crate) use scenario::run_fixture;
use telemetry::{
    CLIENT_TRACE_FILE_ENV, ClientJobTrace, ExperimentIterationDiagnostics, JOB_TRACE_FILE_ENV,
    JobRole, JobRunRecord, JobWorkerTrace, WorkerCgroupStats, WorkerTraceGuard,
    baseline_rotation_for_repeat, compute_job_telemetry_aggregates, enrich_records_from_sqlite,
    read_vmstat_swap, spawn_daemon_status_monitor, wait_for_clean_settle,
};

pub(crate) const FIXTURE_ENV: &str = "BENCH_EXPERIMENT_FIXTURE";

/// Scale mode for phased `W1`–`W3` scenarios.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExperimentMode {
    /// Full documented memory and timing budgets (`1:1` RAM, `1:1` default timings).
    Reference,
    /// Scaled down `1:64` memory and `1:20` timing for quick integration/smoke verification.
    Smoke,
}

/// CLI options for `tinycorgi-bench experiment`.
#[derive(Debug, Args)]
pub(crate) struct ExperimentArgs {
    /// Workloads to run (`all`, `w1`, `w2`, `w3`).
    #[arg(long, value_enum, default_value_t = SuiteFilter::All)]
    suite: SuiteFilter,
    /// Scenario scale (`reference` = 1:1 RAM, `smoke` = scaled down fast fixture).
    #[arg(long, value_enum, default_value_t = ExperimentMode::Reference)]
    mode: ExperimentMode,
    /// Repetitions per `(workload, baseline)` cell (G0 requires >= 3).
    #[arg(long, default_value_t = 3)]
    repeat: usize,
    /// Optional timing/batch divisor (`> 1` accelerates `reference` schedules while keeping 1:1 RAM).
    #[arg(long, default_value_t = 1)]
    time_divisor: u64,
    /// Optional timing/batch divisor applied specifically to W2 (solo->burst 5-minute window).
    #[arg(long)]
    w2_time_divisor: Option<u64>,
    /// Interactive Git+I/O probe polling interval in milliseconds (spec default = 1000 ms).
    #[arg(long, default_value_t = 1000)]
    probe_interval_ms: u64,
    /// Idle baseline probe capture duration in seconds.
    #[arg(long, default_value_t = 10)]
    idle_window_sec: u64,
    /// Maximum cooldown wait in seconds for PSI + swap washout between cells.
    #[arg(long, default_value_t = 40)]
    settle_timeout_sec: u64,
    /// Optional host config TOML to test calibrated thresholds (`on_daemon_unavailable` forced to `fail`).
    #[arg(long)]
    config_toml: Option<PathBuf>,
    /// Label describing the active host config policy in the report (`default`, `calibrated`, etc.).
    #[arg(long)]
    config_label: Option<String>,
    /// Pre-warm `B2` estimator on representative workloads before starting measured runs.
    #[arg(long)]
    warmup: bool,
    /// Optional explicit path to `tinycorgi` binary (defaults to sibling `tinycorgi`).
    #[arg(long)]
    tinycorgi_bin: Option<PathBuf>,
    /// Optional path to write full JSON experiment report.
    #[arg(long)]
    json_out: Option<PathBuf>,
    /// Write the isolated daemon's scheduler decision inputs to a new JSONL file.
    #[arg(long)]
    scheduler_trace: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize)]
struct ExperimentProbeProtocol {
    interval_ms: u64,
    repo_files: usize,
    operations: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ExperimentReport {
    schema_version: u32,
    host_total_mb: u64,
    host_logical_cores: u32,
    os_family: String,
    containment_level: String,
    suite: String,
    mode: ExperimentMode,
    time_divisor: u64,
    w2_time_divisor: u64,
    memory_scale: String,
    config_label: String,
    host_config_toml: String,
    warmed_up: bool,
    repeat: usize,
    baseline_rotation_policy: String,
    psi_supported: bool,
    probe_protocol: ExperimentProbeProtocol,
    idle_baseline: IdleBaseline,
    lease_evidence: LeaseEvidence,
    cells: Vec<CellSummary>,
    iteration_diagnostics: Vec<ExperimentIterationDiagnostics>,
    criteria: Vec<CriterionOutcome>,
    gate_g0_verdict: String,
    gate_g0_notes: Vec<String>,
}

struct ScheduleParams {
    workloads: Vec<WorkloadId>,
    repeats: usize,
    effective_div: u64,
    w2_div: u64,
    probe_interval: Duration,
    idle_window: Duration,
    settle_timeout: Duration,
    require_swap_quiet: bool,
}

impl ScheduleParams {
    fn from_args(args: &ExperimentArgs) -> Self {
        let workloads = match args.suite {
            SuiteFilter::All => G0_WORKLOADS.to_vec(),
            SuiteFilter::W1 => vec![WorkloadId::W1Light],
            SuiteFilter::W2 => vec![WorkloadId::W2HeavyBurst],
            SuiteFilter::W3 => vec![WorkloadId::W3MixedPriority],
        };
        let is_smoke = args.mode == ExperimentMode::Smoke;
        let base_div = if is_smoke {
            20
        } else {
            args.time_divisor.max(1)
        };
        let w2_div = if is_smoke {
            20
        } else {
            args.w2_time_divisor.unwrap_or(base_div).max(1)
        };
        Self {
            workloads,
            repeats: args.repeat.max(1),
            effective_div: base_div,
            w2_div,
            probe_interval: if is_smoke {
                Duration::from_millis(args.probe_interval_ms.clamp(50, 200))
            } else {
                Duration::from_millis(args.probe_interval_ms.max(50))
            },
            idle_window: if is_smoke {
                Duration::from_secs(args.idle_window_sec.clamp(1, 2))
            } else {
                Duration::from_secs(args.idle_window_sec.max(3))
            },
            settle_timeout: if is_smoke {
                Duration::from_secs(5)
            } else {
                Duration::from_secs(args.settle_timeout_sec.max(5))
            },
            require_swap_quiet: args.mode == ExperimentMode::Reference,
        }
    }

    const fn divisor_for(&self, workload: WorkloadId) -> u64 {
        match workload {
            WorkloadId::W2HeavyBurst => self.w2_div,
            WorkloadId::W1Light | WorkloadId::W3MixedPriority => self.effective_div,
        }
    }
}

struct MatrixResults {
    cells: Vec<CellSummary>,
    iteration_diagnostics: Vec<ExperimentIterationDiagnostics>,
    expected_b2_leases: usize,
}

pub(crate) fn enter_worker_trace(workers: u32) -> Option<WorkerTraceGuard> {
    WorkerTraceGuard::enter(workers)
}

pub(crate) async fn run(args: &ExperimentArgs) -> anyhow::Result<()> {
    let tinycorgi_exe = resolve_tinycorgi_bin(args.tinycorgi_bin.as_deref())?;
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let caps = backend.probe_capabilities().await;
    let initial = backend.sample_host_pressure().await?;

    let tmp = tempfile::Builder::new()
        .prefix("tinycorgi_exp_")
        .tempdir()
        .context("create experiment tempdir")?;
    let linux_slice = tmp
        .path()
        .file_name()
        .context("experiment tempdir name")?
        .to_string_lossy()
        .into_owned();
    let wrappers = create_runner_wrappers(tmp.path())?;
    let sock_path = tmp.path().join("bench_daemon").join("sock");
    let (config_path, host_config_toml) =
        write_experiment_config(tmp.path(), args.config_toml.as_deref())?;
    let db_path = tmp.path().join("bench_history.sqlite");
    let lease_log_path = tmp.path().join("b2_lease_records.log");
    let trace_dir = tmp.path().join("job_traces");
    fs::create_dir_all(&trace_dir)?;
    let self_exe = std::env::current_exe().context("resolve tinycorgi-bench path")?;

    let harness = BenchHarness {
        tinycorgi_exe: &tinycorgi_exe,
        wrappers: &wrappers,
        sock_path: &sock_path,
        config_path: &config_path,
        db_path: &db_path,
        lease_log_path: &lease_log_path,
        linux_slice,
        self_exe,
    };

    eprintln!("[experiment] initializing 10,000-file Git+I/O interactive probe repo...");
    let probe_env = Arc::new(GitIoProbeEnv::create()?);
    let daemon_child = start_bench_daemon(&harness, args.scheduler_trace.as_deref()).await?;

    let result = execute_experiment(
        args,
        &harness,
        backend.as_ref(),
        &caps,
        initial,
        &probe_env,
        &trace_dir,
        host_config_toml,
    )
    .await;

    stop_bench_daemon(daemon_child).await;
    let mut report = result?;

    enrich_records_from_sqlite(&db_path, &mut report.iteration_diagnostics);

    print_experiment_summary(&report);
    if let Some(ref out_path) = args.json_out {
        let json = serde_json::to_string_pretty(&report)?;
        fs::write(out_path, json)?;
        println!("Wrote JSON experiment report to {}", out_path.display());
    }
    Ok(())
}

fn write_experiment_config(
    root: &Path,
    override_path: Option<&Path>,
) -> anyhow::Result<(PathBuf, String)> {
    let toml_text = if let Some(path) = override_path {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading --config-toml {}", path.display()))?;
        let mut cfg = HostConfig::from_toml_str(&raw)
            .with_context(|| format!("invalid host config in {}", path.display()))?;
        cfg.policy.on_daemon_unavailable = UnavailablePolicy::Fail;
        toml::to_string_pretty(&cfg)?
    } else {
        BENCH_HOST_CONFIG_TOML.to_string()
    };
    let out_path = root.join("experiment_host_config.toml");
    fs::write(&out_path, &toml_text).context("write experiment host config")?;
    Ok((out_path, toml_text))
}

async fn execute_experiment(
    args: &ExperimentArgs,
    harness: &BenchHarness<'_>,
    backend: &dyn PlatformBackend,
    caps: &PlatformCapabilities,
    initial: HostPressureSample,
    probe_env: &Arc<GitIoProbeEnv>,
    trace_dir: &Path,
    host_config_toml: String,
) -> anyhow::Result<ExperimentReport> {
    let sched = ScheduleParams::from_args(args);
    let _ = wait_for_clean_settle(backend, sched.settle_timeout, sched.require_swap_quiet).await;

    eprintln!(
        "[experiment] measuring idle Git+I/O probe baseline ({}s, interval={}ms)...",
        sched.idle_window.as_secs(),
        sched.probe_interval.as_millis()
    );
    let idle_baseline = probe_env
        .measure_idle_baseline(sched.idle_window, sched.probe_interval)
        .await;

    if args.warmup {
        warmup_experiment_fingerprints(
            &sched.workloads,
            args.mode,
            sched.effective_div,
            initial.logical_cores,
            harness,
            trace_dir,
        )
        .await?;
    }

    let matrix = run_rotated_matrix(
        &sched,
        args.mode,
        initial.logical_cores,
        harness,
        backend,
        probe_env,
        trace_dir,
    )
    .await?;

    let _ = wait_for_clean_settle(backend, Duration::from_secs(15), false).await;
    let lease_evidence =
        collect_experiment_lease_evidence(harness, matrix.expected_b2_leases).await;
    let psi_supported = initial.psi_memory_full_avg10.is_some();
    let (gate_g0_verdict, criteria, gate_g0_notes) = evaluate_gate_g0(&GateInputs {
        cells: &matrix.cells,
        repeat: sched.repeats,
        idle: Some(&idle_baseline),
        psi_supported,
        lease: &lease_evidence,
    });

    Ok(ExperimentReport {
        schema_version: 2,
        host_total_mb: initial.mem_total_mb,
        host_logical_cores: initial.logical_cores,
        os_family: caps.os_family.clone(),
        containment_level: caps.level.to_string(),
        suite: crate::workload_filter_label(args.suite).to_string(),
        mode: args.mode,
        time_divisor: sched.effective_div,
        w2_time_divisor: sched.w2_div,
        memory_scale: if args.mode == ExperimentMode::Smoke {
            "1:64".to_string()
        } else {
            "1:1".to_string()
        },
        config_label: args.config_label.clone().unwrap_or_else(|| {
            if args.config_toml.is_some() {
                "custom".to_string()
            } else {
                "default".to_string()
            }
        }),
        host_config_toml,
        warmed_up: args.warmup,
        repeat: sched.repeats,
        baseline_rotation_policy: "latin_square_per_repeat".to_string(),
        psi_supported,
        probe_protocol: ExperimentProbeProtocol {
            interval_ms: u64::try_from(sched.probe_interval.as_millis()).unwrap_or(u64::MAX),
            repo_files: PROBE_REPO_FILE_COUNT,
            operations: vec![
                "git status --porcelain on 10,000-file repository".to_string(),
                "read & scan 64 KiB source file + write 4 KiB temp file with fsync".to_string(),
            ],
        },
        idle_baseline,
        lease_evidence,
        cells: matrix.cells,
        iteration_diagnostics: matrix.iteration_diagnostics,
        criteria,
        gate_g0_verdict,
        gate_g0_notes,
    })
}

async fn run_rotated_matrix(
    sched: &ScheduleParams,
    mode: ExperimentMode,
    cores: u32,
    harness: &BenchHarness<'_>,
    backend: &dyn PlatformBackend,
    probe_env: &Arc<GitIoProbeEnv>,
    trace_dir: &Path,
) -> anyhow::Result<MatrixResults> {
    let mut per_cell_iters: BTreeMap<(&'static str, &'static str), Vec<IterationMetrics>> =
        BTreeMap::new();
    let mut iteration_diagnostics = Vec::new();
    let mut expected_b2_leases = 0usize;

    for workload in &sched.workloads {
        for iter in 1..=sched.repeats {
            let order = baseline_rotation_for_repeat(iter - 1);
            let order_labels: Vec<String> = order.iter().map(|b| b.label().to_string()).collect();

            for (pos, baseline) in order.into_iter().enumerate() {
                let pre_run =
                    wait_for_clean_settle(backend, sched.settle_timeout, sched.require_swap_quiet)
                        .await;
                let iter_trace_dir =
                    trace_dir.join(format!("{}_{}_r{iter}", workload.label(), baseline.label()));
                eprintln!(
                    "[experiment] running {} {:?} iter={}/{} (order_pos={}/3 pre_psi=({:.2},{:.2}) pre_avail={}MB settled={})",
                    workload.label(),
                    baseline,
                    iter,
                    sched.repeats,
                    pos + 1,
                    pre_run.psi_some_avg10,
                    pre_run.psi_full_avg10,
                    pre_run.mem_available_mb,
                    pre_run.settled_cleanly
                );

                let ctx = IterationContext {
                    iteration: iter,
                    workload: *workload,
                    baseline,
                    order_position: pos + 1,
                    repeat_order: order_labels.clone(),
                    mode,
                    time_divisor: sched.divisor_for(*workload),
                    cores,
                    probe_interval: sched.probe_interval,
                };
                let result = run_experiment_iteration(
                    &ctx,
                    harness,
                    backend,
                    probe_env,
                    pre_run.clone(),
                    &iter_trace_dir,
                )
                .await;
                let (metrics, diag, managed_count) = result.unwrap_or_else(|error| {
                    let mut diag = new_iteration_diagnostics(&ctx, pre_run);
                    diag.excluded_reason = Some(format!("iteration setup failed: {error:#}"));
                    (None, diag, 0)
                });

                if baseline == Baseline::B2Tinycorgi {
                    expected_b2_leases = expected_b2_leases.saturating_add(managed_count);
                }
                if let Some(metrics) = metrics {
                    per_cell_iters
                        .entry((workload.label(), baseline.label()))
                        .or_default()
                        .push(metrics);
                }
                iteration_diagnostics.push(diag);
            }
        }
    }

    let mut cells = Vec::new();
    for workload in &sched.workloads {
        for baseline in [
            Baseline::B0Unmanaged,
            Baseline::B1StaticJ2,
            Baseline::B2Tinycorgi,
        ] {
            if let Some(iters) = per_cell_iters.get(&(workload.label(), baseline.label())) {
                cells.push(summarize_cell(*workload, baseline, iters));
            }
        }
    }

    Ok(MatrixResults {
        cells,
        iteration_diagnostics,
        expected_b2_leases,
    })
}

async fn warmup_experiment_fingerprints(
    workloads: &[WorkloadId],
    mode: ExperimentMode,
    time_divisor: u64,
    cores: u32,
    harness: &BenchHarness<'_>,
    trace_dir: &Path,
) -> anyhow::Result<()> {
    eprintln!("[experiment] running sequential B2 warmup calibration (1:1 RAM, compact hold)...");
    let mut seen_tags = BTreeSet::new();
    let warmup_div = if mode == ExperimentMode::Smoke {
        20
    } else {
        time_divisor.max(10)
    };
    for workload in workloads {
        let specs = scenario::jobs_with_time_divisor(*workload, mode, 1, cores, warmup_div);
        for (idx, job) in specs.into_iter().enumerate() {
            let Some(mut work) = job.workload else {
                continue;
            };
            if !seen_tags.insert((work.runner, work.target_tag)) {
                continue;
            }
            work.default_workers = cores.clamp(1, 2);
            let trace_path = trace_dir.join(format!("warmup_{}_{idx}.json", work.target_tag));
            let mut cmd =
                workload_command(Baseline::B2Tinycorgi, work, None, harness, None, job.lock)?;
            job.fixture.configure(&mut cmd)?;
            cmd.env(JOB_TRACE_FILE_ENV, &trace_path);
            let mut child = cmd.spawn().context("spawn warmup calibration job")?;
            let status = wait_with_timeout(&mut child, Duration::from_secs(120)).await;
            if !status.is_ok_and(|s| s.success()) {
                eprintln!("[experiment] warmup warning: {} exited non-zero", job.id);
            }
        }
    }
    Ok(())
}

struct IterationContext {
    iteration: usize,
    workload: WorkloadId,
    baseline: Baseline,
    order_position: usize,
    repeat_order: Vec<String>,
    mode: ExperimentMode,
    time_divisor: u64,
    cores: u32,
    probe_interval: Duration,
}

fn new_iteration_diagnostics(
    ctx: &IterationContext,
    pre_run: telemetry::PreRunPressure,
) -> ExperimentIterationDiagnostics {
    let excluded_reason =
        (!pre_run.settled_cleanly).then(|| "pre-run pressure did not settle".to_string());
    ExperimentIterationDiagnostics {
        iteration: ctx.iteration,
        repeat_order: ctx.repeat_order.clone(),
        order_position: ctx.order_position,
        workload: ctx.workload.label().to_string(),
        baseline: ctx.baseline.label().to_string(),
        pre_run,
        excluded_reason,
        elapsed_ms: None,
        successful_makespan_ms: None,
        job_failures: None,
        expected_jobs: None,
        task_errors: Vec::new(),
        probe_ticks: Vec::new(),
        pswpin_delta: None,
        pswpout_delta: None,
        probe_git_p95_ms: None,
        probe_io_p95_ms: None,
        probe_failed_ticks: None,
        daemon_status: None,
        job_telemetry: telemetry::JobTelemetrySummary::default(),
        jobs: Vec::new(),
    }
}

async fn run_experiment_iteration(
    ctx: &IterationContext,
    harness: &BenchHarness<'_>,
    backend: &dyn PlatformBackend,
    probe_env: &Arc<GitIoProbeEnv>,
    pre_run: telemetry::PreRunPressure,
    iter_trace_dir: &Path,
) -> anyhow::Result<(
    Option<IterationMetrics>,
    ExperimentIterationDiagnostics,
    usize,
)> {
    let mut diag = new_iteration_diagnostics(ctx, pre_run);
    if diag.excluded_reason.is_some() {
        return Ok((None, diag, 0));
    }
    fs::create_dir_all(iter_trace_dir)?;
    let stop_flag = Arc::new(AtomicBool::new(false));
    let pressure_handle = spawn_pressure_sampler(backend, Arc::clone(&stop_flag)).await?;
    let probe_handle = probe_env.spawn_probe(ctx.probe_interval, Arc::clone(&stop_flag));
    let status_handle = (ctx.baseline == Baseline::B2Tinycorgi)
        .then(|| spawn_daemon_status_monitor(harness.sock_path, Arc::clone(&stop_flag)));

    let scheduled = scenario::jobs_with_time_divisor(
        ctx.workload,
        ctx.mode,
        ctx.iteration,
        ctx.cores,
        ctx.time_divisor,
    );
    let expected_jobs = scheduled.len();
    let managed_jobs_count = scheduled.iter().filter(|j| j.workload.is_some()).count();

    let wall_start = Instant::now();
    let records = spawn_and_join_jobs(scheduled, ctx.baseline, harness, iter_trace_dir).await;
    let elapsed_ms = u64::try_from(wall_start.elapsed().as_millis()).unwrap_or(u64::MAX);
    stop_flag.store(true, Ordering::Relaxed);
    let probe = probe_handle.await;
    let pressure = pressure_handle.await;
    let (records, mut task_errors) = records?;
    let (excluded_reason, successful_makespan_ms) =
        completion_measurement(expected_jobs, &records, elapsed_ms);
    for error in [probe.as_ref().err(), pressure.as_ref().err()]
        .into_iter()
        .flatten()
    {
        task_errors.push(error.to_string());
    }
    let probe_ticks = probe.unwrap_or_default();
    let probe_summary = summarize_probe_ticks(&probe_ticks);
    let (min_mem_available_mb, peak_psi_some_avg10, peak_psi_full_avg10) =
        pressure.unwrap_or((0, 0.0, 0.0));
    let daemon_status = if let Some(h) = status_handle {
        h.await.ok()
    } else {
        None
    };

    let post_swap = read_vmstat_swap();
    let pswpin_delta = post_swap.pswpin.saturating_sub(diag.pre_run.pswpin);
    let pswpout_delta = post_swap.pswpout.saturating_sub(diag.pre_run.pswpout);

    let managed: Vec<&JobRunRecord> = records.iter().filter(|r| r.role.is_managed()).collect();
    let failures = u32::try_from(managed.iter().filter(|r| !r.success).count()).unwrap_or(u32::MAX);
    let interactive_ms = telemetry::median_opt_u64(
        managed
            .iter()
            .filter(|r| r.role.is_interactive())
            .map(|r| r.wall_ms),
    );

    let metrics = IterationMetrics {
        iteration: ctx.iteration,
        elapsed_ms,
        makespan_ms: successful_makespan_ms,
        interactive_job_ms: interactive_ms,
        probe_samples: probe_summary.samples,
        probe_p50_ms: probe_summary.p50_ms,
        probe_p95_ms: probe_summary.p95_ms,
        probe_p99_ms: probe_summary.p99_ms,
        min_mem_available_mb,
        peak_psi_some_avg10,
        peak_psi_full_avg10,
        job_failures: failures,
    };

    diag.elapsed_ms = Some(elapsed_ms);
    diag.successful_makespan_ms = successful_makespan_ms;
    diag.job_failures = Some(failures);
    diag.expected_jobs = Some(expected_jobs);
    diag.task_errors = task_errors;
    diag.probe_ticks = probe_ticks;
    diag.pswpin_delta = Some(pswpin_delta);
    diag.pswpout_delta = Some(pswpout_delta);
    diag.probe_git_p95_ms = (probe_summary.samples > 0).then_some(probe_summary.git_p95_ms);
    diag.probe_io_p95_ms = (probe_summary.samples > 0).then_some(probe_summary.io_p95_ms);
    diag.probe_failed_ticks = Some(probe_summary.failed_ticks);
    diag.daemon_status = daemon_status;
    diag.job_telemetry = compute_job_telemetry_aggregates(ctx.workload, &records);
    diag.jobs = records;
    diag.excluded_reason = excluded_reason
        .or_else(|| (!diag.task_errors.is_empty()).then(|| "iteration task failed".to_string()));
    let eligible = diag.excluded_reason.is_none();
    Ok((eligible.then_some(metrics), diag, managed_jobs_count))
}

fn completion_measurement(
    expected_jobs: usize,
    jobs: &[JobRunRecord],
    elapsed_ms: u64,
) -> (Option<String>, Option<u64>) {
    if expected_jobs == 0 || jobs.len() != expected_jobs {
        return (
            Some(format!(
                "incomplete job records: {} of {expected_jobs}",
                jobs.len()
            )),
            None,
        );
    }
    (
        None,
        jobs.iter().all(|job| job.success).then_some(elapsed_ms),
    )
}

async fn spawn_pressure_sampler(
    backend: &dyn PlatformBackend,
    stop_flag: Arc<AtomicBool>,
) -> anyhow::Result<tokio::task::JoinHandle<(u64, f64, f64)>> {
    let initial_sample = backend.sample_host_pressure().await?;
    Ok(tokio::spawn(async move {
        let mut min_avail = initial_sample.mem_available_mb;
        let mut max_some = initial_sample.psi_memory_some_avg10.unwrap_or(0.0);
        let mut max_full = initial_sample.psi_memory_full_avg10.unwrap_or(0.0);
        let probe_backend = current_backend();
        while !stop_flag.load(Ordering::Relaxed) {
            if let Ok(sample) = probe_backend.sample_host_pressure().await {
                min_avail = min_avail.min(sample.mem_available_mb);
                max_some = max_some.max(sample.psi_memory_some_avg10.unwrap_or(0.0));
                max_full = max_full.max(sample.psi_memory_full_avg10.unwrap_or(0.0));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        (min_avail, max_some, max_full)
    }))
}

async fn spawn_and_join_jobs(
    scheduled: Vec<scenario::ScheduledJob>,
    baseline: Baseline,
    harness: &BenchHarness<'_>,
    iter_trace_dir: &Path,
) -> anyhow::Result<(Vec<JobRunRecord>, Vec<String>)> {
    let max_schedule_ms = scheduled
        .iter()
        .map(|j| j.release_ms.saturating_add(600_000))
        .max()
        .unwrap_or(600_000);
    let job_timeout = Duration::from_millis(max_schedule_ms.max(120_000));
    let jobs = scheduled
        .into_iter()
        .map(|job| {
            let command = build_scheduled_command(&job, baseline, harness)?;
            Ok((job, command))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let tokio_start = tokio::time::Instant::now();
    let mut join_set = tokio::task::JoinSet::new();

    for (idx, (job, mut cmd)) in jobs.into_iter().enumerate() {
        let trace_path = iter_trace_dir.join(format!("job_{idx:02}_{}.json", job.id));
        let client_path = trace_path.with_extension("client.json");
        let managed = baseline == Baseline::B2Tinycorgi && job.workload.is_some();
        cmd.env(JOB_TRACE_FILE_ENV, &trace_path)
            .env_remove(CLIENT_TRACE_FILE_ENV);
        if managed {
            cmd.env(CLIENT_TRACE_FILE_ENV, &client_path);
        }

        let release_at = tokio_start + Duration::from_millis(job.release_ms);
        join_set.spawn(async move {
            tokio::time::sleep_until(release_at).await;
            let job_clock = Instant::now();
            let mut observed = WorkerCgroupStats::default();
            let status_res = match cmd.spawn() {
                Ok(mut child) => {
                    let wait = wait_with_timeout(&mut child, job_timeout);
                    tokio::pin!(wait);
                    let mut sample = tokio::time::interval(Duration::from_millis(250));
                    sample.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        tokio::select! {
                            status = &mut wait => break status,
                            _ = sample.tick(), if managed => {
                                if let Some(stats) = read_trace::<JobWorkerTrace>(&trace_path)
                                    .and_then(|trace| trace.sample_managed_cgroup())
                                {
                                    observed.merge(&stats);
                                }
                            }
                        }
                    }
                }
                Err(err) => Err(err),
            };
            let wall_ms = u64::try_from(job_clock.elapsed().as_millis()).unwrap_or(u64::MAX);
            let worker = read_trace::<JobWorkerTrace>(&trace_path);
            let client = managed
                .then(|| read_trace::<ClientJobTrace>(&client_path))
                .flatten();
            build_job_run_record(
                &job,
                wall_ms,
                &status_res,
                worker.as_ref(),
                client,
                observed,
            )
        });
    }

    let mut records = Vec::new();
    let mut task_errors = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok(record) => records.push(record),
            Err(error) => task_errors.push(error.to_string()),
        }
    }
    Ok((records, task_errors))
}

fn build_scheduled_command(
    job: &scenario::ScheduledJob,
    baseline: Baseline,
    harness: &BenchHarness<'_>,
) -> anyhow::Result<Command> {
    if let Some(spec) = job.workload {
        let lease_log = (baseline == Baseline::B2Tinycorgi).then_some(harness.lease_log_path);
        let mut c = workload_command(baseline, spec, None, harness, lease_log, job.lock)?;
        job.fixture.configure(&mut c)?;
        return Ok(c);
    }

    let mut direct = Command::new(&harness.self_exe);
    direct
        .process_group(0)
        .kill_on_drop(true)
        .args([
            "worker",
            "--runner",
            "external",
            "--base-mb",
            "0",
            "--per-worker-mb",
            "0",
            "--work-ms",
            "0",
            "--default-workers",
            "1",
        ])
        .env_remove("TINYCORGI_LEASE")
        .env_remove("BENCH_LEASE_LOG")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    job.fixture.configure(&mut direct)?;
    Ok(direct)
}

fn read_trace<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

fn build_job_run_record(
    job: &scenario::ScheduledJob,
    wall_ms: u64,
    status_res: &std::io::Result<std::process::ExitStatus>,
    trace: Option<&JobWorkerTrace>,
    client_trace: Option<ClientJobTrace>,
    mut observed: WorkerCgroupStats,
) -> JobRunRecord {
    let (exit_code, signal, success, error) = match status_res {
        Ok(st) => (st.code(), st.signal(), st.success(), None),
        Err(error) => (None, None, false, Some(error.to_string())),
    };
    if let Some(final_stats) = trace.and_then(|t| t.cgroup.as_ref()) {
        observed.merge(final_stats);
    }
    if let Some(client) = client_trace.as_ref().filter(|t| {
        t.workload_exited_ms.is_some()
            && trace
                .and_then(JobWorkerTrace::managed_cgroup_path)
                .is_some()
    }) {
        // The client uses zero for backend counters that were never sampled.
        observed.high_events = observed
            .high_events
            .max((client.memory_high_events > 0).then_some(client.memory_high_events));
        observed.oom_kill_events = observed
            .oom_kill_events
            .max((client.oom_kills > 0).then_some(client.oom_kills));
    }
    let queue_wait_ms = client_trace
        .as_ref()
        .and_then(ClientJobTrace::queue_wait_ms);
    let exec_ms = client_trace
        .as_ref()
        .and_then(ClientJobTrace::exec_ms)
        .or_else(|| trace.and_then(|t| t.exec_ms));
    let allocated_workers = client_trace
        .as_ref()
        .filter(|t| t.allocated_workers > 0)
        .map(|t| t.allocated_workers)
        .or_else(|| trace.map(|t| t.allocated_workers));
    let lease_id = client_trace
        .as_ref()
        .filter(|t| !t.lease_id.is_empty())
        .map(|t| t.lease_id.clone())
        .or_else(|| trace.and_then(|t| t.lease_id.clone()));

    let role = match job.workload {
        None => JobRole::External,
        Some(w) if w.interactive => JobRole::Interactive,
        Some(w) if w.background => JobRole::Background,
        Some(_) => JobRole::Normal,
    };

    JobRunRecord {
        id: job.id.to_string(),
        runner: job
            .workload
            .map_or_else(|| "external".to_string(), |w| w.runner.to_string()),
        release_ms: job.release_ms,
        role,
        exit_code,
        signal,
        error,
        success,
        wall_ms,
        client_trace,
        queue_wait_ms,
        exec_ms,
        allocated_workers,
        lease_id,
        cgroup_memory_high_events: observed.high_events,
        cgroup_memory_max_events: observed.max_events,
        cgroup_oom_kill_events: observed.oom_kill_events,
        cgroup_peak_mb: observed.peak_mb,
        cgroup_observation: observed.observation,
        daemon_reservation_mb: None,
        daemon_duration_ms: None,
        outcome_class: None,
    }
}

async fn collect_experiment_lease_evidence(
    harness: &BenchHarness<'_>,
    expected_workload_lease_records: usize,
) -> LeaseEvidence {
    let probe = probe_lease_grant(harness).await;
    let raw = fs::read_to_string(harness.lease_log_path).unwrap_or_default();
    let records: Vec<&str> = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    let distinct: BTreeSet<&str> = records.iter().copied().collect();

    let mut notes = Vec::new();
    if probe.lease_id.is_none() {
        notes.push(format!(
            "dedicated lease probe obtained no lease (exit={:?}, stderr={})",
            probe.exit_code, probe.stderr
        ));
    }
    if records.len() < expected_workload_lease_records {
        notes.push(format!(
            "only {} of {} expected B2 jobs recorded a granted lease id",
            records.len(),
            expected_workload_lease_records
        ));
    }

    let verified = probe.lease_id.is_some()
        && expected_workload_lease_records > 0
        && records.len() == expected_workload_lease_records
        && distinct.len() == records.len();

    LeaseEvidence {
        isolated_host_config: harness.config_path.display().to_string(),
        fail_closed_policy: "on_daemon_unavailable = fail".to_string(),
        isolated_socket: harness.sock_path.display().to_string(),
        isolated_db: harness.db_path.display().to_string(),
        linux_slice: harness.linux_slice.clone(),
        daemon_args: vec![
            "daemon".to_string(),
            "--socket".to_string(),
            harness.sock_path.display().to_string(),
            "--config".to_string(),
            harness.config_path.display().to_string(),
            "--db".to_string(),
            harness.db_path.display().to_string(),
        ],
        probe_lease_id: probe.lease_id,
        probe_exit_code: probe.exit_code,
        probe_stderr: probe.stderr,
        workload_lease_records: records.len(),
        distinct_lease_ids: distinct.len(),
        expected_workload_lease_records,
        verified,
        notes,
    }
}

fn print_experiment_summary(report: &ExperimentReport) {
    println!(
        "\ntinycorgi Phased G0 Experiment Report ({}, level={}, {} MB RAM, {} cores, suite={}, mode={:?}, div={}, w2_div={}, ram={}, cfg={}, warmup={}, repeat={})",
        report.os_family,
        report.containment_level,
        report.host_total_mb,
        report.host_logical_cores,
        report.suite,
        report.mode,
        report.time_divisor,
        report.w2_time_divisor,
        report.memory_scale,
        report.config_label,
        report.warmed_up,
        report.repeat
    );
    println!(
        "{:<24} {:<14} {:>10} {:>11} {:>10} {:>11} {:>9} {:>9} {:>8} {:>7}",
        "Workload",
        "Baseline",
        "Makespan",
        "Interactive",
        "ProbeP95",
        "MinAvailMB",
        "PsiSome",
        "PsiFull",
        "Failures",
        "FailRuns"
    );
    for c in &report.cells {
        let inter = c
            .median_interactive_ms
            .map_or_else(|| "-".to_string(), |ms| format!("{ms}ms"));
        println!(
            "{:<24} {:<14} {:>10} {:>11} {:>8.2}ms {:>11} {:>8.2} {:>8.2} {:>8} {:>7}/{}",
            c.workload,
            c.baseline,
            c.median_makespan_ms
                .map_or_else(|| "-".to_string(), |ms| format!("{ms}ms")),
            inter,
            c.median_probe_p95_ms,
            c.min_mem_available_mb,
            c.max_psi_some_avg10,
            c.max_psi_full_avg10,
            c.total_failures,
            c.failed_runs,
            c.runs
        );
    }

    println!(
        "\nIdle Git+I/O baseline ({} files): p50={:.2}ms p95={:.2}ms p99={:.2}ms ({} samples / {}ms)",
        report.probe_protocol.repo_files,
        report.idle_baseline.p50_ms,
        report.idle_baseline.p95_ms,
        report.idle_baseline.p99_ms,
        report.idle_baseline.samples,
        report.idle_baseline.window_ms
    );

    print_iteration_diagnostics(&report.iteration_diagnostics);

    println!("\nG0 criteria:");
    for criterion in &report.criteria {
        println!(
            "  [{:?}] {} — {}",
            criterion.status, criterion.requirement, criterion.measurement
        );
    }
    println!("\nGate G0 Verdict: {}", report.gate_g0_verdict);
    for note in &report.gate_g0_notes {
        println!("  - {note}");
    }
}

fn print_iteration_diagnostics(diagnostics: &[ExperimentIterationDiagnostics]) {
    println!(
        "\nStep 2 Per-Iteration Diagnostics (order, pre-PSI, queue wait vs exec, workers, memory.high):"
    );
    for d in diagnostics {
        if let Some(reason) = &d.excluded_reason {
            println!(
                "  {} {} r{} excluded: {reason}",
                d.workload, d.baseline, d.iteration
            );
            continue;
        }
        let telemetry = &d.job_telemetry;
        let qwait = telemetry
            .median_queue_wait_ms
            .map_or_else(|| "-".to_string(), |v| format!("{v}ms"));
        let exec = telemetry
            .median_exec_ms
            .map_or_else(|| "-".to_string(), |v| format!("{v}ms"));
        let throttle = d.daemon_status.as_ref().map_or_else(
            || "-".to_string(),
            |s| format!("{:.0}%", s.throttle_ratio_pct),
        );
        println!(
            "  {} {} r{} [pos={}] pre_psi=({:.2},{:.2}) settled={} swap_d=({:?},{:?}) wait={} exec={} mem_high={:?} workers={:?} throttled={}",
            d.workload,
            d.baseline,
            d.iteration,
            d.order_position,
            d.pre_run.psi_some_avg10,
            d.pre_run.psi_full_avg10,
            d.pre_run.settled_cleanly,
            d.pswpin_delta,
            d.pswpout_delta,
            qwait,
            exec,
            telemetry.total_cgroup_memory_high_events,
            telemetry.observed_worker_counts,
            throttle
        );
        if let Some(ref w2) = telemetry.w2_phases {
            println!(
                "    w2_phases: solo_inter_exec={:?}ms wait={:?}ms w={:?} | burst_inter_exec={:?}ms wait={:?}ms | bg_span={:?}ms bg_w={:?}",
                w2.solo_interactive_median_exec_ms,
                w2.solo_interactive_median_wait_ms,
                w2.solo_interactive_workers,
                w2.burst_interactive_median_exec_ms,
                w2.burst_interactive_median_wait_ms,
                w2.burst_background_span_ms,
                w2.burst_background_workers
            );
        }
    }
}

#[cfg(test)]
mod scoring_tests {
    use super::*;

    #[test]
    fn unsettled_attempt_has_an_exclusion_reason_and_no_measurements() {
        let ctx = IterationContext {
            iteration: 1,
            workload: WorkloadId::W1Light,
            baseline: Baseline::B2Tinycorgi,
            order_position: 1,
            repeat_order: vec![Baseline::B2Tinycorgi.label().into()],
            mode: ExperimentMode::Smoke,
            time_divisor: 20,
            cores: 4,
            probe_interval: Duration::from_millis(200),
        };
        let diagnostic = new_iteration_diagnostics(&ctx, telemetry::PreRunPressure::default());
        assert!(diagnostic.excluded_reason.is_some());
        assert_eq!(diagnostic.expected_jobs, None);
        assert_eq!(diagnostic.elapsed_ms, None);
        assert!(diagnostic.jobs.is_empty());
    }

    #[test]
    fn incomplete_and_timed_out_jobs_cannot_be_scored_as_completed() {
        let scenario =
            scenario::jobs_with_time_divisor(WorkloadId::W1Light, ExperimentMode::Smoke, 1, 4, 20);
        let build_record = |status| {
            build_job_run_record(
                &scenario[0],
                250,
                &status,
                None,
                None,
                WorkerCgroupStats::default(),
            )
        };
        let complete = build_record(Ok(std::process::ExitStatus::from_raw(0)));
        assert_eq!(
            completion_measurement(1, std::slice::from_ref(&complete), 250),
            (None, Some(250))
        );
        let missing = completion_measurement(2, &[complete], 250);
        assert_eq!(missing.0.as_deref(), Some("incomplete job records: 1 of 2"));
        assert_eq!(missing.1, None);
        let timed_out = build_record(Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "test job timed out",
        )));
        assert_eq!(timed_out.error.as_deref(), Some("test job timed out"));
        assert_eq!(completion_measurement(1, &[timed_out], 250), (None, None));
    }
}
