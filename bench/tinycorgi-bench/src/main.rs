//! Synthetic multi-agent contention benchmark harness (`B0` vs `B1` vs `B2`) and interactive
//! latency probe for Phase 0 Gate `G0` validation (`docs/BENCHMARKS_AND_TESTING.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;
use tinycorgi_core::platform::{PlatformBackend, current_backend};
use tinycorgi_protocol::LeaseId;
use tokio::process::Command;

#[cfg(target_os = "linux")]
mod experiment;
mod phase_shadow;
mod replay;
mod reservation_shadow;
mod shadow_score;

const PROBE_INTERVAL: Duration = Duration::from_millis(20);
const PROBE_SCRATCH_KIB: usize = 1024;
const WORKLOAD_TIMEOUT: Duration = Duration::from_secs(60);

/// Window during which the interactive probe runs on an otherwise idle host, using the exact same
/// probe routine as the loaded runs, to produce the `G0` idle baseline.
const IDLE_PROBE_WINDOW: Duration = Duration::from_secs(3);

/// `docs/BENCHMARKS_AND_TESTING.md` recommends at least 3 repetitions per `(baseline, workload)` cell.
const G0_REQUIRED_REPEAT: usize = 3;
/// `G0` criterion 4: `PSI memory.full avg10 < 5%` for `B2`.
const G0_MAX_PSI_FULL_AVG10: f64 = 5.0;
/// `G0` criterion 2: `B2` probe p95 must be at least `3x` lower than `B0` (`B2 <= B0 / 3`).
const G0_INTERACTIVE_MAX_B0_RATIO: f64 = 1.0 / 3.0;
/// `G0` criterion 2: `B2` probe p95 must stay within `2.5x` of the idle probe p95.
const G0_INTERACTIVE_MAX_IDLE_FACTOR: f64 = 2.5;
/// `G0` criterion 3: `W1` effective makespan `B2 <= 1.10 * B1` (expressed in permille).
const G0_W1_MAKESPAN_PERMILLE_B2_OVER_B1: u128 = 1100;
/// `G0` criterion 3: `W2` makespan at least `25%` faster than `B1` (`B2 <= 0.75 * B1`, in permille).
const G0_W2_MAKESPAN_PERMILLE_B2_OVER_B1: u128 = 750;
/// `G0` criterion 1: `B2` false-failure rate must be at least `80%` below the `B0` rate.
const G0_FALSE_FAILURE_REDUCTION: f64 = 0.8;

/// Workloads the full `G0` matrix must cover; used to detect partial suites.
pub(crate) const G0_WORKLOADS: [WorkloadId; 3] = [
    WorkloadId::W1Light,
    WorkloadId::W2HeavyBurst,
    WorkloadId::W3MixedPriority,
];
const G0_BASELINES: [Baseline; 3] = [
    Baseline::B0Unmanaged,
    Baseline::B1StaticJ2,
    Baseline::B2Tinycorgi,
];

/// Isolated, fail-closed host policy for the benchmark sandbox.
///
/// With `on_daemon_unavailable = "fail"` a `B2` job can only succeed when the isolated daemon is
/// reachable and grants a lease, so `B2` failures can never be masked by fail-open execution
/// (`INV-10` is deliberately inverted for measurement integrity).
pub(crate) const BENCH_HOST_CONFIG_TOML: &str = r#"schema_version = 1

[policy]
on_daemon_unavailable = "fail"
"#;

#[derive(Debug, Parser)]
#[command(
    name = "tinycorgi-bench",
    version,
    about = "M0 contention benchmark suite and interactive latency probe"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Runs benchmarks comparing B0 (unmanaged), B1 (static -j2), and B2 (tinycorgi).
    Run(RunBenchArgs),
    /// Measures the phased W1–W3 scenarios with Git/I/O and per-job telemetry.
    #[cfg(target_os = "linux")]
    Experiment(experiment::ExperimentArgs),
    /// Compare a static worker cap, machine presets, and machine presets with one command slot.
    #[cfg(target_os = "linux")]
    ComparePresets(experiment::presets::CompareArgs),
    /// Compare preset one-slot, preset concurrent, and daemon admission on a shared cgroup slice.
    #[cfg(target_os = "linux")]
    CompareAdmission(experiment::admission::CompareAdmissionArgs),
    /// Compare preset one/two-slot, preset concurrent, and daemon admission over real mixed jobs.
    #[cfg(target_os = "linux")]
    CompareMixedAdmission(experiment::mixed::CompareMixedAdmissionArgs),
    /// Compare a finite Linux `MemoryHigh` with an unlimited threshold under the same hard and swap caps.
    #[cfg(target_os = "linux")]
    CompareMemoryHigh(experiment::memory_high::CompareMemoryHighArgs),
    /// Replay scheduler decisions from a complete benchmark trace.
    Replay(replay::ReplayArgs),
    /// Evaluate fixed start offsets against held-out sampled cgroup profiles.
    PhaseShadow(phase_shadow::PhaseShadowArgs),
    /// Compare reservation models offline over a documented run chronology (`R5` shadow only).
    ReservationShadow(reservation_shadow::ReservationShadowArgs),
    /// Score a bounded shadow-probe trace or replay existing scheduler traces read-only.
    ShadowScore(shadow_score::ShadowScoreArgs),
    /// Internal synthetic CPU+RAM worker invoked via cargo/pytest/vitest wrapper scripts.
    Worker(WorkerArgs),
    /// Internal lease evidence probe: prints the `TINYCORGI_LEASE` this process was granted.
    LeaseProbe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum SuiteFilter {
    All,
    W1,
    W2,
    W3,
}

#[derive(Debug, clap::Args)]
struct RunBenchArgs {
    /// Number of repetitions per (baseline, workload) cell (spec recommends >= 3).
    #[arg(long, default_value_t = 3)]
    repeat: usize,
    /// Workloads to run (`all`, `w1`, `w2`, `w3`).
    #[arg(long, value_enum, default_value_t = SuiteFilter::All)]
    suite: SuiteFilter,
    /// Optional explicit path to `tinycorgi` binary (defaults to sibling `tinycorgi`).
    #[arg(long)]
    tinycorgi_bin: Option<PathBuf>,
    /// Optional path to write full JSON benchmark report.
    #[arg(long)]
    json_out: Option<PathBuf>,
}

#[derive(Debug, clap::Args)]
struct WorkerArgs {
    /// Emulated runner syntax (`cargo`, `pytest`, `vitest`).
    #[arg(long)]
    runner: String,
    /// Fixed baseline RAM in megabytes held by the parent process.
    #[arg(long, default_value_t = 128)]
    base_mb: u64,
    /// RAM in megabytes allocated per parallel worker.
    #[arg(long, default_value_t = 256)]
    per_worker_mb: u64,
    /// Active compute + memory hold duration per run in milliseconds.
    #[arg(long, default_value_t = 1200)]
    work_ms: u64,
    /// Default unmanaged worker count when no worker flag was injected.
    #[arg(long, default_value_t = 4)]
    default_workers: u32,
    /// Trailing runner-style arguments (e.g., `test -j 2`, `-n 2`, `run --maxWorkers 2`).
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    runner_args: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) enum Baseline {
    B0Unmanaged,
    B1StaticJ2,
    B2Tinycorgi,
}

impl Baseline {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::B0Unmanaged => "B0_unmanaged",
            Self::B1StaticJ2 => "B1_static_j2",
            Self::B2Tinycorgi => "B2_tinycorgi",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) enum WorkloadId {
    W1Light,
    W2HeavyBurst,
    W3MixedPriority,
}

impl WorkloadId {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::W1Light => "W1_light_parallel",
            Self::W2HeavyBurst => "W2_heavy_4agent_burst",
            Self::W3MixedPriority => "W3_mixed_priority_burst",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct IterationMetrics {
    pub(crate) iteration: usize,
    pub(crate) elapsed_ms: u64,
    pub(crate) makespan_ms: Option<u64>,
    pub(crate) interactive_job_ms: Option<u64>,
    pub(crate) probe_samples: usize,
    pub(crate) probe_p50_ms: f64,
    pub(crate) probe_p95_ms: f64,
    pub(crate) probe_p99_ms: f64,
    pub(crate) min_mem_available_mb: u64,
    pub(crate) peak_psi_some_avg10: f64,
    pub(crate) peak_psi_full_avg10: f64,
    pub(crate) job_failures: u32,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CellSummary {
    pub(crate) workload: String,
    pub(crate) baseline: String,
    pub(crate) runs: usize,
    pub(crate) failed_runs: usize,
    pub(crate) false_failure_rate_pct: f64,
    pub(crate) median_makespan_ms: Option<u64>,
    pub(crate) median_interactive_ms: Option<u64>,
    pub(crate) median_probe_p95_ms: f64,
    pub(crate) median_probe_p99_ms: f64,
    pub(crate) worst_probe_p99_ms: f64,
    pub(crate) min_mem_available_mb: u64,
    pub(crate) max_psi_some_avg10: f64,
    pub(crate) max_psi_full_avg10: f64,
    pub(crate) total_failures: u32,
    pub(crate) iterations: Vec<IterationMetrics>,
}

/// Idle-host probe baseline captured with the same probe routine used during loaded runs.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct IdleBaseline {
    pub(crate) window_ms: u64,
    pub(crate) samples: usize,
    pub(crate) p50_ms: f64,
    pub(crate) p95_ms: f64,
    pub(crate) p99_ms: f64,
}

/// Self-describing definition of the interactive latency probe recorded with every report.
#[derive(Debug, Clone, Serialize)]
struct ProbeProtocol {
    interval_ms: u64,
    scratch_kib: usize,
    operations: Vec<String>,
    diverges_from_docs: Vec<String>,
}

/// Provenance proof that `B2` jobs really executed under daemon-granted leases.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct LeaseEvidence {
    pub(crate) isolated_host_config: String,
    pub(crate) fail_closed_policy: String,
    pub(crate) isolated_socket: String,
    pub(crate) isolated_db: String,
    pub(crate) linux_slice: String,
    pub(crate) daemon_args: Vec<String>,
    pub(crate) probe_lease_id: Option<String>,
    pub(crate) probe_exit_code: Option<i32>,
    pub(crate) probe_stderr: String,
    pub(crate) workload_lease_records: usize,
    pub(crate) distinct_lease_ids: usize,
    pub(crate) expected_workload_lease_records: usize,
    pub(crate) verified: bool,
    pub(crate) notes: Vec<String>,
}

/// Outcome of one measurable `G0` requirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum GateStatus {
    /// Measured and satisfied.
    Pass,
    /// Measured and violated.
    Fail,
    /// Not measurable (absent data, partial suite, or fewer repeats than required).
    Incomplete,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CriterionOutcome {
    pub(crate) id: &'static str,
    pub(crate) requirement: &'static str,
    pub(crate) measurement: String,
    pub(crate) status: GateStatus,
}

#[derive(Debug, Clone, Serialize)]
struct BenchmarkReport {
    host_total_mb: u64,
    host_logical_cores: u32,
    os_family: String,
    containment_level: String,
    suite: String,
    baselines: Vec<String>,
    repeat: usize,
    psi_supported: bool,
    probe_protocol: ProbeProtocol,
    idle_baseline: Option<IdleBaseline>,
    lease_evidence: LeaseEvidence,
    cells: Vec<CellSummary>,
    criteria: Vec<CriterionOutcome>,
    scenario_notes: Vec<String>,
    gate_g0_verdict: String,
    gate_g0_notes: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct WorkloadJobSpec {
    pub(crate) runner: &'static str,
    pub(crate) target_tag: &'static str,
    pub(crate) base_mb: u64,
    pub(crate) per_worker_mb: u64,
    pub(crate) work_ms: u64,
    pub(crate) default_workers: u32,
    pub(crate) interactive: bool,
    pub(crate) background: bool,
    pub(crate) session_name: &'static str,
}

impl WorkloadJobSpec {
    pub(crate) const fn heavy(
        runner: &'static str,
        target_tag: &'static str,
        base_mb: u64,
        per_worker_mb: u64,
        work_ms: u64,
        session_name: &'static str,
    ) -> Self {
        Self {
            runner,
            target_tag,
            base_mb,
            per_worker_mb,
            work_ms,
            default_workers: 4,
            interactive: false,
            background: false,
            session_name,
        }
    }

    const fn background(
        runner: &'static str,
        target_tag: &'static str,
        base_mb: u64,
        per_worker_mb: u64,
        work_ms: u64,
        session_name: &'static str,
    ) -> Self {
        Self {
            runner,
            target_tag,
            base_mb,
            per_worker_mb,
            work_ms,
            default_workers: 4,
            interactive: false,
            background: true,
            session_name,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let res = match cli.command {
        Commands::Worker(args) => run_synthetic_worker(&args),
        #[cfg(target_os = "linux")]
        Commands::Experiment(args) => experiment::run(&args).await,
        #[cfg(target_os = "linux")]
        Commands::ComparePresets(args) => experiment::presets::run(&args).await,
        #[cfg(target_os = "linux")]
        Commands::CompareAdmission(args) => Box::pin(experiment::admission::run(&args)).await,
        #[cfg(target_os = "linux")]
        Commands::CompareMixedAdmission(args) => Box::pin(experiment::mixed::run(&args)).await,
        #[cfg(target_os = "linux")]
        Commands::CompareMemoryHigh(args) => experiment::memory_high::run(&args).await,
        Commands::LeaseProbe => return run_lease_probe(),
        Commands::Run(args) => run_benchmark_suite(&args).await,
        Commands::Replay(args) => replay::run(&args),
        Commands::PhaseShadow(args) => phase_shadow::run(&args),
        Commands::ReservationShadow(args) => reservation_shadow::run(&args),
        Commands::ShadowScore(args) => return shadow_score::run(&args),
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("[tinycorgi-bench] error: {err:#}");
            ExitCode::from(1)
        }
    }
}

#[cfg_attr(not(target_os = "linux"), expect(clippy::unnecessary_wraps))]
fn run_synthetic_worker(args: &WorkerArgs) -> anyhow::Result<()> {
    if args.runner == "pytest" && args.runner_args.iter().any(|a| a == "--help") {
        println!("  -n, --numprocesses   synthetic pytest-xdist worker count");
        return Ok(());
    }

    record_lease_provenance();

    let workers = synthetic_worker_count(
        &args.runner,
        &args.runner_args,
        args.default_workers,
        std::env::var_os("TINYCORGI_LEASE").is_some(),
    );
    #[cfg(target_os = "linux")]
    let _trace_guard = experiment::enter_worker_trace(workers);
    #[cfg(target_os = "linux")]
    if let Some(fixture) = std::env::var_os(experiment::FIXTURE_ENV) {
        return experiment::run_fixture(&fixture, workers);
    }

    let total_mb = args
        .base_mb
        .saturating_add(args.per_worker_mb.saturating_mul(u64::from(workers)));

    // Fixed computational work budget (~total CPU ops) split evenly across `workers` threads,
    // so adding threads up to physical core count speeds up work until contention degrades throughput.
    let total_work_batches: u64 = args.work_ms.saturating_mul(160);
    let batches_per_worker = (total_work_batches / u64::from(workers)).max(20);

    // Allocate per-worker memory across worker threads touching 4 KiB pages + real CPU churn.
    let per_thread_mb = (total_mb / u64::from(workers)).max(16);
    std::thread::scope(|scope| {
        for idx in 0..workers {
            let chunk_mb = usize::try_from(if idx == 0 {
                per_thread_mb + (total_mb % u64::from(workers))
            } else {
                per_thread_mb
            })
            .unwrap_or(64);
            scope.spawn(move || {
                exercise_worker_memory_and_cpu(chunk_mb, batches_per_worker);
            });
        }
    });
    Ok(())
}

/// Appends the daemon-granted lease id of this job to `$BENCH_LEASE_LOG` when the harness set it.
///
/// This is in-band provenance for the `B2` cells: every managed job only records a line when the
/// `tinycorgi` client actually injected `TINYCORGI_LEASE` from a granted lease.
fn record_lease_provenance() {
    let Some(log_path) = std::env::var_os("BENCH_LEASE_LOG") else {
        return;
    };
    let Ok(lease) = std::env::var("TINYCORGI_LEASE") else {
        return;
    };
    if lease.is_empty() {
        return;
    }
    if let Ok(mut file) = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
    {
        // Single `write_all` keeps concurrent worker appends from interleaving mid-record.
        let _ = file.write_all(format!("{lease}\n").as_bytes());
    }
}

/// Prints the granted `TINYCORGI_LEASE` on stdout, exiting non-zero when no lease was granted.
fn run_lease_probe() -> ExitCode {
    match std::env::var("TINYCORGI_LEASE") {
        Ok(lease) if !lease.is_empty() => {
            println!("{lease}");
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("[tinycorgi-bench] lease-probe: no TINYCORGI_LEASE granted");
            ExitCode::from(2)
        }
    }
}

fn exercise_worker_memory_and_cpu(chunk_mb: usize, batches: u64) {
    let byte_len = chunk_mb.saturating_mul(1024 * 1024);
    let mut buffer = vec![0u8; byte_len];
    // Touch every 4 KiB page upfront so Linux kernel commits physical anonymous RSS.
    for (i, slot) in buffer.iter_mut().step_by(4096).enumerate() {
        *slot = (i & 0xff) as u8;
    }

    let mut page_idx = 0usize;
    let mut acc: u64 = 0x9e37_79b9_7f4a_7c15;

    for _ in 0..batches {
        for _ in 0..25_000 {
            acc = acc.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            std::hint::black_box(acc);
        }
        if !buffer.is_empty() {
            for _ in 0..64 {
                buffer[page_idx] = (acc & 0xff) as u8;
                page_idx = (page_idx + 4096 * 17) % buffer.len();
            }
        }
    }
    std::hint::black_box((acc, buffer.first().copied()));
}

fn synthetic_worker_count(runner: &str, args: &[String], default: u32, managed: bool) -> u32 {
    // A managed pytest invocation without `-n` runs serially. B0 uses the fixture's worker default.
    let fallback = if runner == "pytest" && managed {
        1
    } else {
        default
    };
    parse_worker_count(runner, args)
        .unwrap_or(fallback)
        .clamp(1, 32)
}

fn parse_worker_count(runner: &str, args: &[String]) -> Option<u32> {
    let flags: &[&str] = match runner {
        "cargo" => &["-j", "--jobs", "--test-threads"],
        "pytest" => &["-n", "--numprocesses"],
        "vitest" => &["--maxWorkers"],
        _ => &["-j", "--jobs"],
    };

    for (idx, arg) in args.iter().enumerate() {
        for name in flags {
            if arg == *name {
                return args.get(idx + 1).and_then(|v| v.parse::<u32>().ok());
            }
            if let Some(rest) = arg.strip_prefix(&format!("{name}=")) {
                return rest.parse::<u32>().ok();
            }
            if *name == "-j"
                && arg.starts_with("-j")
                && let Ok(n) = arg[2..].parse::<u32>()
            {
                return Some(n);
            }
            if *name == "-n"
                && arg.starts_with("-n")
                && let Ok(n) = arg[2..].parse::<u32>()
            {
                return Some(n);
            }
        }
    }
    None
}

/// Shared sandbox paths and binaries required to spawn `B0`/`B1`/`B2` jobs.
pub(crate) struct BenchHarness<'a> {
    pub(crate) tinycorgi_exe: &'a Path,
    pub(crate) wrappers: &'a BTreeMap<&'static str, PathBuf>,
    pub(crate) sock_path: &'a Path,
    pub(crate) config_path: &'a Path,
    pub(crate) db_path: &'a Path,
    pub(crate) lease_log_path: &'a Path,
    pub(crate) linux_slice: String,
    pub(crate) self_exe: PathBuf,
}

async fn run_benchmark_suite(args: &RunBenchArgs) -> anyhow::Result<()> {
    anyhow::ensure!(
        cfg!(unix),
        "the benchmark runner fixtures require a Unix shell"
    );
    let tinycorgi_exe = resolve_tinycorgi_bin(args.tinycorgi_bin.as_deref())?;
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let caps = backend.probe_capabilities().await;
    let initial = backend.sample_host_pressure().await?;

    let tmp = tempfile::Builder::new()
        .prefix("tinycorgi_bench_")
        .tempdir()
        .context("create bench tempdir")?;
    let linux_slice = tmp
        .path()
        .file_name()
        .context("benchmark tempdir name")?
        .to_string_lossy()
        .into_owned();
    let wrappers = create_runner_wrappers(tmp.path())?;
    let sock_path = tmp.path().join("bench_daemon").join("sock");
    let config_path = write_isolated_host_config(tmp.path())?;
    let db_path = tmp.path().join("bench_history.sqlite");
    let lease_log_path = tmp.path().join("b2_lease_records.log");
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

    let daemon_child = start_bench_daemon(&harness, None).await?;
    let bench_result = execute_matrix(args, &harness, backend.as_ref(), &caps, initial).await;
    stop_bench_daemon(daemon_child).await;

    let report = bench_result?;
    print_report_table(&report);

    if let Some(ref out_path) = args.json_out {
        let json = serde_json::to_string_pretty(&report)?;
        fs::write(out_path, json)?;
        println!("Wrote JSON benchmark report to {}", out_path.display());
    }
    Ok(())
}

/// Writes the isolated fail-closed host policy used by both the bench daemon and every `B2` client.
fn write_isolated_host_config(root: &Path) -> anyhow::Result<PathBuf> {
    let path = root.join("bench_host_config.toml");
    fs::write(&path, BENCH_HOST_CONFIG_TOML).context("write isolated bench host config")?;
    Ok(path)
}

async fn execute_matrix(
    args: &RunBenchArgs,
    harness: &BenchHarness<'_>,
    backend: &dyn PlatformBackend,
    caps: &tinycorgi_protocol::PlatformCapabilities,
    initial: tinycorgi_core::scheduler::HostPressureSample,
) -> anyhow::Result<BenchmarkReport> {
    let workloads = match args.suite {
        SuiteFilter::All => G0_WORKLOADS.to_vec(),
        SuiteFilter::W1 => vec![WorkloadId::W1Light],
        SuiteFilter::W2 => vec![WorkloadId::W2HeavyBurst],
        SuiteFilter::W3 => vec![WorkloadId::W3MixedPriority],
    };
    let baselines = [
        Baseline::B2Tinycorgi,
        Baseline::B1StaticJ2,
        Baseline::B0Unmanaged,
    ];

    // Ensure host PSI has cooled down cleanly after compilation before calibrating B2.
    wait_for_psi_settle(backend, Duration::from_secs(20)).await;
    // Idle baseline is measured with the identical probe routine while nothing else runs.
    let idle_baseline = measure_idle_baseline(IDLE_PROBE_WINDOW).await;
    warmup_b2_estimator(harness, initial.mem_available_mb).await?;

    let mut cells = Vec::new();
    let repeats = args.repeat.max(1);

    for workload in &workloads {
        // Wait for host PSI avg10 to cool down between workloads after B0 bursts.
        wait_for_psi_settle(backend, Duration::from_secs(25)).await;
        for baseline in baselines {
            let mut iterations = Vec::with_capacity(repeats);
            for iter in 1..=repeats {
                let m = run_single_iteration(
                    iter,
                    *workload,
                    baseline,
                    harness,
                    backend,
                    initial.mem_available_mb,
                )
                .await?;
                iterations.push(m);
            }
            cells.push(summarize_cell(*workload, baseline, &iterations));
        }
    }

    let lease_evidence = collect_lease_evidence(harness, &cells, initial.mem_available_mb).await;
    let psi_supported = initial.psi_memory_full_avg10.is_some();
    let (gate_g0_verdict, criteria, gate_g0_notes) = evaluate_gate_g0(&GateInputs {
        cells: &cells,
        repeat: repeats,
        idle: Some(&idle_baseline),
        psi_supported,
        lease: &lease_evidence,
    });

    Ok(BenchmarkReport {
        host_total_mb: initial.mem_total_mb,
        host_logical_cores: initial.logical_cores,
        os_family: caps.os_family.clone(),
        containment_level: caps.level.to_string(),
        suite: workload_filter_label(args.suite).to_string(),
        baselines: baselines.iter().map(|b| b.label().to_string()).collect(),
        repeat: repeats,
        psi_supported,
        probe_protocol: probe_protocol(),
        idle_baseline: Some(idle_baseline),
        lease_evidence,
        cells,
        criteria,
        scenario_notes: scenario_divergence_notes(),
        gate_g0_verdict,
        gate_g0_notes,
    })
}

pub(crate) fn workload_filter_label(filter: SuiteFilter) -> &'static str {
    match filter {
        SuiteFilter::All => "all",
        SuiteFilter::W1 => "w1",
        SuiteFilter::W2 => "w2",
        SuiteFilter::W3 => "w3",
    }
}

fn probe_protocol() -> ProbeProtocol {
    ProbeProtocol {
        interval_ms: u64::try_from(PROBE_INTERVAL.as_millis()).unwrap_or(u64::MAX),
        scratch_kib: PROBE_SCRATCH_KIB,
        operations: vec![
            format!(
                "touch {PROBE_SCRATCH_KIB} KiB scratch buffer once per 4 KiB page"
            ),
            "fs::metadata(/proc/meminfo) syscall round-trip".to_string(),
        ],
        diverges_from_docs: vec![
            "docs probe runs `git status --porcelain` on a 10k-file repo; bench probe touches a 1 MiB buffer instead".to_string(),
            "docs probe parses a 64 KiB file and fsyncs a 4 KiB temp file; bench probe performs a metadata() syscall".to_string(),
            "docs probe interval is 1000 ms; bench probe interval is 20 ms".to_string(),
        ],
    }
}

/// Records how the synthetic `W1`/`W2`/`W3` scenarios differ from the documented workloads, so
/// `G0` numbers are never presented as a literal reproduction of `docs/BENCHMARKS_AND_TESTING.md`.
fn scenario_divergence_notes() -> Vec<String> {
    vec![
        "docs W1 = 4 agents incl. a delayed 3.8 GB linker peak; bench W1 = 2 light runner jobs without a delayed peak".to_string(),
        "docs W2 = single-agent to multi-agent transition over 5 minutes; bench W2 = 6 heavy agents started together (no interactive phase)".to_string(),
        "docs W3 = external 4 GB tsserver/Docker pressure spike; bench W3 = 4 background jobs + 1 interactive job (no external allocator)".to_string(),
        "docs workloads are real cargo/pytest/vitest/go suites; bench workloads are synthetic CPU+RAM churn workers".to_string(),
    ]
}

async fn measure_idle_baseline(window: Duration) -> IdleBaseline {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let handle = spawn_interactive_probe(Arc::clone(&stop_flag));
    tokio::time::sleep(window).await;
    stop_flag.store(true, Ordering::Relaxed);
    let samples = handle.await.unwrap_or_default();
    IdleBaseline {
        window_ms: u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
        samples: samples.len(),
        p50_ms: percentile_f64(&samples, 0.50),
        p95_ms: percentile_f64(&samples, 0.95),
        p99_ms: percentile_f64(&samples, 0.99),
    }
}

fn memory_tier(mem_available_mb: u64) -> (u64, u64) {
    let target_job_mb = ((mem_available_mb * 85 / 100) / 6).clamp(512, 1300);
    let base = (target_job_mb / 6).max(128);
    let per_worker = ((target_job_mb - base) / 4).max(128);
    (base, per_worker)
}

async fn warmup_b2_estimator(
    harness: &BenchHarness<'_>,
    mem_available_mb: u64,
) -> anyhow::Result<()> {
    let (base, per_worker) = memory_tier(mem_available_mb);

    // Calibrate light, heavy, and interactive fingerprints separately so MemoryModel predicts each class accurately.
    let profiles = [
        ("cargo", "w1_light", base, per_worker / 2, 1u32),
        ("cargo", "w1_light", base, per_worker / 2, 3u32),
        ("vitest", "w1_light", base, per_worker / 2, 1u32),
        ("vitest", "w1_light", base, per_worker / 2, 3u32),
        ("cargo", "w2_heavy", base, per_worker, 1u32),
        ("cargo", "w2_heavy", base, per_worker, 3u32),
        ("pytest", "w2_heavy", base, per_worker, 1u32),
        ("pytest", "w2_heavy", base, per_worker, 3u32),
        ("vitest", "w2_heavy", base, per_worker, 1u32),
        ("vitest", "w2_heavy", base, per_worker, 3u32),
        ("cargo", "w3_interactive", 128, 96, 1u32),
        ("cargo", "w3_interactive", 128, 96, 2u32),
    ];

    for (runner, tag, b, w_mb, workers) in profiles {
        let mut spec = WorkloadJobSpec::heavy(runner, tag, b, w_mb, 200, "warmup");
        spec.default_workers = workers;
        // Calibration runs are excluded from lease-record counts (`lease_log` = None).
        let mut child =
            spawn_workload_job(Baseline::B2Tinycorgi, spec, Some(workers), harness, None)?;
        let status = wait_for_workload(&mut child).await;
        if !status.is_ok_and(|status| status.success()) {
            eprintln!("[bench] calibration failed for {runner} {tag} with {workers} workers");
        }
    }
    Ok(())
}

async fn wait_for_workload(
    child: &mut tokio::process::Child,
) -> std::io::Result<std::process::ExitStatus> {
    wait_with_timeout(child, WORKLOAD_TIMEOUT).await
}

async fn wait_with_timeout(
    child: &mut tokio::process::Child,
    limit: Duration,
) -> std::io::Result<std::process::ExitStatus> {
    if let Ok(status) = tokio::time::timeout(limit, child.wait()).await {
        return status;
    }
    let _ = terminate_benchmark_job(child).await;
    Err(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("job timed out after {limit:?}"),
    ))
}

async fn terminate_benchmark_job(
    child: &mut tokio::process::Child,
) -> std::io::Result<std::process::ExitStatus> {
    #[cfg(target_os = "linux")]
    if let Some(group) = child.id().and_then(|id| i32::try_from(id).ok()) {
        // SAFETY: all benchmark jobs are spawned in a group led by this unreaped child.
        unsafe { libc::kill(-group, libc::SIGKILL) };
    }
    let _ = child.start_kill();
    tokio::time::timeout(Duration::from_secs(3), child.wait())
        .await
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::TimedOut, error))?
}

async fn wait_for_psi_settle(backend: &dyn PlatformBackend, max_wait: Duration) {
    let deadline = tokio::time::Instant::now() + max_wait;
    while tokio::time::Instant::now() < deadline {
        let Ok(sample) = backend.sample_host_pressure().await else {
            return;
        };
        let full_ok = sample.psi_memory_full_avg10.is_none_or(|v| v <= 1.0);
        let some_ok = sample.psi_memory_some_avg10.is_none_or(|v| v <= 4.5);
        if full_ok && some_ok {
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn workload_jobs_for(workload: WorkloadId, mem_available_mb: u64) -> Vec<WorkloadJobSpec> {
    // Scale 6-agent burst conservatively against MemAvailable (~85% across 6 concurrent B0 jobs)
    // so both memory pressure and CPU oversubscription materialize cleanly without risking VM OOM.
    let (base, per_worker) = memory_tier(mem_available_mb);

    match workload {
        WorkloadId::W1Light => vec![
            WorkloadJobSpec::heavy("cargo", "w1_light", base, per_worker / 2, 700, "w1_a"),
            WorkloadJobSpec::heavy("vitest", "w1_light", base, per_worker / 2, 700, "w1_b"),
        ],
        WorkloadId::W2HeavyBurst => vec![
            WorkloadJobSpec::heavy("cargo", "w2_heavy", base, per_worker, 900, "agent_1"),
            WorkloadJobSpec::heavy("cargo", "w2_heavy", base, per_worker, 900, "agent_2"),
            WorkloadJobSpec::heavy("pytest", "w2_heavy", base, per_worker, 900, "agent_3"),
            WorkloadJobSpec::heavy("vitest", "w2_heavy", base, per_worker, 900, "agent_4"),
            WorkloadJobSpec::heavy("cargo", "w2_heavy", base, per_worker, 900, "agent_5"),
            WorkloadJobSpec::heavy("pytest", "w2_heavy", base, per_worker, 900, "agent_6"),
        ],
        WorkloadId::W3MixedPriority => vec![
            WorkloadJobSpec::background("cargo", "w2_heavy", base, per_worker, 1100, "bg_1"),
            WorkloadJobSpec::background("pytest", "w2_heavy", base, per_worker, 1100, "bg_2"),
            WorkloadJobSpec::background("vitest", "w2_heavy", base, per_worker, 1100, "bg_3"),
            WorkloadJobSpec::background("cargo", "w2_heavy", base, per_worker, 1100, "bg_4"),
            WorkloadJobSpec {
                runner: "cargo",
                target_tag: "w3_interactive",
                base_mb: 128,
                per_worker_mb: 96,
                work_ms: 350,
                default_workers: 2,
                interactive: true,
                background: false,
                session_name: "interactive_dev",
            },
        ],
    }
}

async fn run_single_iteration(
    iteration: usize,
    workload: WorkloadId,
    baseline: Baseline,
    harness: &BenchHarness<'_>,
    backend: &dyn PlatformBackend,
    mem_available_mb: u64,
) -> anyhow::Result<IterationMetrics> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let probe_handle = spawn_interactive_probe(Arc::clone(&stop_flag));

    let sampler_stop = Arc::clone(&stop_flag);
    let initial_sample = backend.sample_host_pressure().await?;
    let pressure_handle = tokio::spawn(async move {
        let mut min_avail = initial_sample.mem_available_mb;
        let mut max_some = initial_sample.psi_memory_some_avg10.unwrap_or(0.0);
        let mut max_full = initial_sample.psi_memory_full_avg10.unwrap_or(0.0);
        let probe_backend = current_backend();
        while !sampler_stop.load(Ordering::Relaxed) {
            if let Ok(sample) = probe_backend.sample_host_pressure().await {
                min_avail = min_avail.min(sample.mem_available_mb);
                max_some = max_some.max(sample.psi_memory_some_avg10.unwrap_or(0.0));
                max_full = max_full.max(sample.psi_memory_full_avg10.unwrap_or(0.0));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        (min_avail, max_some, max_full)
    });

    let specs = workload_jobs_for(workload, mem_available_mb);
    let wall_start = Instant::now();
    let mut join_set = tokio::task::JoinSet::new();

    for spec in specs {
        if spec.interactive && workload == WorkloadId::W3MixedPriority {
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let lease_log = (baseline == Baseline::B2Tinycorgi).then_some(harness.lease_log_path);
        let mut child = spawn_workload_job(baseline, spec, None, harness, lease_log)?;
        let job_start = Instant::now();
        let is_interactive = spec.interactive;
        join_set.spawn(async move {
            let status = wait_for_workload(&mut child).await;
            (is_interactive, job_start.elapsed(), status)
        });
    }

    let mut failures = 0u32;
    let mut interactive_ms = None;

    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok((is_interactive, elapsed, Ok(status))) => {
                if !status.success() {
                    failures = failures.saturating_add(1);
                }
                if is_interactive {
                    interactive_ms = Some(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
                }
            }
            Ok((_, _, Err(_))) | Err(_) => {
                failures = failures.saturating_add(1);
            }
        }
    }

    let makespan_ms = u64::try_from(wall_start.elapsed().as_millis()).unwrap_or(u64::MAX);
    stop_flag.store(true, Ordering::Relaxed);

    let probe_samples = probe_handle.await.unwrap_or_default();
    let (min_mem_available_mb, peak_psi_some_avg10, peak_psi_full_avg10) =
        pressure_handle.await.unwrap_or((0, 0.0, 0.0));

    // Brief cooldown between iterations so kernel PSI avg10 settles slightly.
    tokio::time::sleep(Duration::from_millis(400)).await;

    if std::env::var_os("BENCH_TRACE").is_some() {
        eprintln!(
            "[bench] {:?} {:?} iter={} makespan={}ms inter={:?}ms p95={:.2}ms p99={:.2}ms min_avail={}MB psi=({:.2},{:.2})",
            workload,
            baseline,
            iteration,
            makespan_ms,
            interactive_ms,
            percentile_f64(&probe_samples, 0.95),
            percentile_f64(&probe_samples, 0.99),
            min_mem_available_mb,
            peak_psi_some_avg10,
            peak_psi_full_avg10
        );
    }

    Ok(IterationMetrics {
        iteration,
        elapsed_ms: makespan_ms,
        makespan_ms: (failures == 0).then_some(makespan_ms),
        interactive_job_ms: interactive_ms,
        probe_samples: probe_samples.len(),
        probe_p50_ms: percentile_f64(&probe_samples, 0.50),
        probe_p95_ms: percentile_f64(&probe_samples, 0.95),
        probe_p99_ms: percentile_f64(&probe_samples, 0.99),
        min_mem_available_mb,
        peak_psi_some_avg10,
        peak_psi_full_avg10,
        job_failures: failures,
    })
}

fn spawn_interactive_probe(stop_flag: Arc<AtomicBool>) -> tokio::task::JoinHandle<Vec<f64>> {
    tokio::task::spawn_blocking(move || {
        let mut latencies_ms = Vec::new();
        while !stop_flag.load(Ordering::Relaxed) {
            let t0 = Instant::now();
            let mut scratch = vec![0x5Au8; PROBE_SCRATCH_KIB * 1024];
            for idx in (0..scratch.len()).step_by(4096) {
                scratch[idx] = (idx & 0xff) as u8;
            }
            let _ = fs::metadata("/proc/meminfo");
            std::hint::black_box(&scratch);
            latencies_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            std::thread::sleep(PROBE_INTERVAL);
        }
        latencies_ms
    })
}

fn spawn_workload_job(
    baseline: Baseline,
    spec: WorkloadJobSpec,
    explicit_override: Option<u32>,
    harness: &BenchHarness<'_>,
    lease_log: Option<&Path>,
) -> anyhow::Result<tokio::process::Child> {
    workload_command(baseline, spec, explicit_override, harness, lease_log, None)?
        .spawn()
        .with_context(|| format!("failed to spawn benchmark job {}", spec.runner))
}

pub(crate) fn workload_command(
    baseline: Baseline,
    spec: WorkloadJobSpec,
    explicit_override: Option<u32>,
    harness: &BenchHarness<'_>,
    lease_log: Option<&Path>,
    lock: Option<&str>,
) -> anyhow::Result<Command> {
    let wrapper_path = harness
        .wrappers
        .get(spec.runner)
        .context("missing runner wrapper path")?;

    let mut runner_args = match spec.runner {
        "cargo" => vec![
            "test".to_string(),
            "-p".to_string(),
            spec.target_tag.to_string(),
        ],
        "pytest" => vec![format!("tests/{}", spec.target_tag)],
        "vitest" => vec!["run".to_string(), format!("src/{}", spec.target_tag)],
        _ => Vec::new(),
    };

    if let Some(explicit) = explicit_override {
        append_explicit_worker_flag(spec.runner, explicit, &mut runner_args);
    } else if baseline == Baseline::B1StaticJ2 {
        append_explicit_worker_flag(spec.runner, 2, &mut runner_args);
    }

    let mut cmd = match baseline {
        Baseline::B0Unmanaged | Baseline::B1StaticJ2 => {
            let mut direct = Command::new(wrapper_path);
            direct.args(&runner_args);
            direct
        }
        Baseline::B2Tinycorgi => {
            let mut managed = Command::new(harness.tinycorgi_exe);
            let prio = if spec.interactive {
                "interactive"
            } else if spec.background {
                "background"
            } else {
                "normal"
            };
            managed
                .args(["run", "--no-autostart", "--priority", prio, "--socket"])
                .arg(harness.sock_path)
                .args(["--config"])
                .arg(harness.config_path);
            if let Some(lock) = lock {
                managed.args(["--lock", lock]);
            }
            managed
                .arg("--")
                .arg(wrapper_path)
                .args(&runner_args)
                .env("TINYCORGI_SESSION_ID", spec.session_name)
                .env("TINYCORGI_SLICE", &harness.linux_slice);
            managed
        }
    };

    #[cfg(target_os = "linux")]
    cmd.process_group(0);
    cmd.kill_on_drop(true)
        .env("BENCH_BASE_MB", spec.base_mb.to_string())
        .env("BENCH_PER_WORKER_MB", spec.per_worker_mb.to_string())
        .env("BENCH_WORK_MS", spec.work_ms.to_string())
        .env("BENCH_DEFAULT_WORKERS", spec.default_workers.to_string())
        .env_remove("TINYCORGI_LEASE")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());

    if let Some(log_path) = lease_log {
        cmd.env("BENCH_LEASE_LOG", log_path);
    } else {
        cmd.env_remove("BENCH_LEASE_LOG");
    }

    Ok(cmd)
}

fn append_explicit_worker_flag(runner: &str, workers: u32, args: &mut Vec<String>) {
    match runner {
        "cargo" => {
            args.push("-j".to_string());
            args.push(workers.to_string());
        }
        "pytest" => {
            args.push("-n".to_string());
            args.push(workers.to_string());
        }
        "vitest" => {
            args.push("--maxWorkers".to_string());
            args.push(workers.to_string());
        }
        _ => {}
    }
}

pub(crate) fn create_runner_wrappers(
    root: &Path,
) -> anyhow::Result<BTreeMap<&'static str, PathBuf>> {
    let self_exe = std::env::current_exe().context("resolve tinycorgi-bench path")?;
    let bin_dir = root.join("wrappers");
    fs::create_dir_all(&bin_dir)?;

    let mut map = BTreeMap::new();
    for runner in ["cargo", "pytest", "vitest"] {
        let path = bin_dir.join(runner);
        let script = format!(
            "#!/bin/sh\nexec \"{}\" worker --runner \"{runner}\" --base-mb \"${{BENCH_BASE_MB:-128}}\" --per-worker-mb \"${{BENCH_PER_WORKER_MB:-256}}\" --work-ms \"${{BENCH_WORK_MS:-1000}}\" --default-workers \"${{BENCH_DEFAULT_WORKERS:-4}}\" -- \"$@\"\n",
            self_exe.display()
        );
        fs::write(&path, script)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755))?;
        }
        map.insert(runner, path);
    }
    Ok(map)
}

pub(crate) fn resolve_tinycorgi_bin(explicit: Option<&Path>) -> anyhow::Result<PathBuf> {
    if let Some(p) = explicit {
        return Ok(p.to_path_buf());
    }
    let current = std::env::current_exe()?;
    if let Some(dir) = current.parent() {
        let sibling = dir.join(if cfg!(windows) {
            "tinycorgi.exe"
        } else {
            "tinycorgi"
        });
        if sibling.exists() {
            return Ok(sibling);
        }
    }
    anyhow::bail!("could not locate tinycorgi binary; pass --tinycorgi-bin")
}

pub(crate) async fn start_bench_daemon(
    harness: &BenchHarness<'_>,
    scheduler_trace: Option<&Path>,
) -> anyhow::Result<tokio::process::Child> {
    let mut command = Command::new(harness.tinycorgi_exe);
    command.arg("daemon");
    let mut stderr = std::process::Stdio::null();
    if let Some(path) = scheduler_trace {
        command.arg("--scheduler-trace").arg(path);
        let log_path = path.with_extension("daemon.log");
        let mut log = std::fs::OpenOptions::new();
        log.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            log.mode(0o600);
        }
        stderr = std::process::Stdio::from(
            log.open(&log_path)
                .with_context(|| format!("create benchmark daemon log {}", log_path.display()))?,
        );
    }
    let mut child = command
        .arg("--socket")
        .arg(harness.sock_path)
        .args(["--config"])
        .arg(harness.config_path)
        .args(["--db"])
        .arg(harness.db_path)
        .env("TINYCORGI_SLICE", &harness.linux_slice)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::null())
        .stderr(stderr)
        .spawn()
        .context("spawn tinycorgi daemon for bench")?;

    let mut last_connect_error = None;
    for _ in 0..80 {
        if let Some(status) = child.try_wait()? {
            anyhow::bail!("benchmark daemon exited before its listener was ready: {status}");
        }
        match tinycorgi_core::ipc::connect_local_verified(harness.sock_path).await {
            Ok(_) => return Ok(child),
            Err(error) => last_connect_error = Some(error),
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    anyhow::bail!(
        "bench daemon did not become ready at {}: {}",
        harness.sock_path.display(),
        last_connect_error.expect("benchmark attempted to connect")
    )
}

pub(crate) async fn stop_bench_daemon(mut child: tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id()
        && let Ok(pid_i32) = i32::try_from(pid)
    {
        // SAFETY: terminates the dedicated benchmark daemon spawned by this process.
        unsafe {
            libc::kill(pid_i32, libc::SIGTERM);
        }
    }
    let _ = child.wait().await;
}

pub(crate) fn summarize_cell(
    workload: WorkloadId,
    baseline: Baseline,
    iters: &[IterationMetrics],
) -> CellSummary {
    // A failed iteration lacks an effective makespan until it finishes successfully, including any retry time.
    let median_makespan_ms = iters
        .iter()
        .map(|i| i.makespan_ms)
        .collect::<Option<Vec<_>>>()
        .and_then(|mut durations| {
            durations.sort_unstable();
            durations.get(durations.len() / 2).copied()
        });

    let mut interactive_times: Vec<u64> =
        iters.iter().filter_map(|i| i.interactive_job_ms).collect();
    interactive_times.sort_unstable();
    let median_interactive_ms = if interactive_times.is_empty() {
        None
    } else {
        Some(interactive_times[interactive_times.len() / 2])
    };

    let (median_probe_p95_ms, median_probe_p99_ms, worst_probe_p99_ms) =
        if iters.iter().any(|iteration| iteration.probe_samples == 0) {
            // A zero percentile is treated as missing evidence by G0.
            (0.0, 0.0, 0.0)
        } else {
            let mut p95s: Vec<f64> = iters.iter().map(|i| i.probe_p95_ms).collect();
            let mut p99s: Vec<f64> = iters.iter().map(|i| i.probe_p99_ms).collect();
            p95s.sort_by(f64::total_cmp);
            p99s.sort_by(f64::total_cmp);
            (
                p95s[p95s.len() / 2],
                p99s[p99s.len() / 2],
                p99s.last().copied().unwrap_or(0.0),
            )
        };

    let min_mem_available_mb = iters
        .iter()
        .map(|i| i.min_mem_available_mb)
        .min()
        .unwrap_or(0);
    let max_psi_some_avg10 = iters
        .iter()
        .map(|i| i.peak_psi_some_avg10)
        .fold(0.0, f64::max);
    let max_psi_full_avg10 = iters
        .iter()
        .map(|i| i.peak_psi_full_avg10)
        .fold(0.0, f64::max);
    let total_failures = iters.iter().map(|i| i.job_failures).sum();
    let failed_runs = iters.iter().filter(|i| i.job_failures > 0).count();
    let false_failure_rate_pct = if iters.is_empty() {
        0.0
    } else {
        f64::from(u32::try_from(failed_runs).unwrap_or(u32::MAX)) * 100.0
            / f64::from(u32::try_from(iters.len()).unwrap_or(u32::MAX))
    };

    CellSummary {
        workload: workload.label().to_string(),
        baseline: baseline.label().to_string(),
        runs: iters.len(),
        failed_runs,
        false_failure_rate_pct,
        median_makespan_ms,
        median_interactive_ms,
        median_probe_p95_ms,
        median_probe_p99_ms,
        worst_probe_p99_ms,
        min_mem_available_mb,
        max_psi_some_avg10,
        max_psi_full_avg10,
        total_failures,
        iterations: iters.to_vec(),
    }
}

/// Probe of a single dedicated `tinycorgi run` used as positive lease evidence.
pub(crate) struct LeaseProbeOutcome {
    pub(crate) lease_id: Option<String>,
    pub(crate) exit_code: Option<i32>,
    pub(crate) stderr: String,
}

/// Runs one dedicated `tinycorgi run` through the isolated fail-closed sandbox and captures the
/// `TINYCORGI_LEASE` it granted, which is only set when the daemon actually granted a lease.
pub(crate) async fn probe_lease_grant(harness: &BenchHarness<'_>) -> LeaseProbeOutcome {
    let mut command = Command::new(harness.tinycorgi_exe);
    command
        .kill_on_drop(true)
        .args(["run", "--priority", "normal", "--no-autostart", "--socket"])
        .arg(harness.sock_path)
        .args(["--config"])
        .arg(harness.config_path)
        .arg("--")
        .arg(&harness.self_exe)
        .arg("lease-probe")
        .env("TINYCORGI_SLICE", &harness.linux_slice)
        .env_remove("TINYCORGI_LEASE")
        .stdin(std::process::Stdio::null());
    let output = tokio::time::timeout(WORKLOAD_TIMEOUT, command.output())
        .await
        .unwrap_or_else(|err| Err(std::io::Error::new(std::io::ErrorKind::TimedOut, err)));

    match output {
        Ok(out) => {
            let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let lease_id = LeaseId::try_new(raw).ok().map(|id| id.as_str().to_string());
            let stderr = String::from_utf8_lossy(&out.stderr)
                .lines()
                .take(4)
                .collect::<Vec<_>>()
                .join(" | ");
            LeaseProbeOutcome {
                lease_id,
                exit_code: out.status.code(),
                stderr,
            }
        }
        Err(err) => LeaseProbeOutcome {
            lease_id: None,
            exit_code: None,
            stderr: format!("lease probe did not complete: {err}"),
        },
    }
}

/// Builds the `B2` lease provenance record from the dedicated probe plus the in-band per-job
/// lease records written by the synthetic workers.
async fn collect_lease_evidence(
    harness: &BenchHarness<'_>,
    cells: &[CellSummary],
    mem_available_mb: u64,
) -> LeaseEvidence {
    let probe = probe_lease_grant(harness).await;

    let mut expected_workload_lease_records = 0usize;
    for cell in cells
        .iter()
        .filter(|c| c.baseline == Baseline::B2Tinycorgi.label())
    {
        let Some(workload) = G0_WORKLOADS
            .into_iter()
            .find(|w| w.label() == cell.workload)
        else {
            continue;
        };
        expected_workload_lease_records = expected_workload_lease_records.saturating_add(
            cell.runs
                .saturating_mul(workload_jobs_for(workload, mem_available_mb).len()),
        );
    }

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
    notes.push(
        "B2 calibration/warmup runs are excluded from lease-record counts; fail-closed host policy means an unleased B2 job exits non-zero".to_string(),
    );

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

/// Inputs shared by every `G0` criterion evaluator.
pub(crate) struct GateInputs<'a> {
    pub(crate) cells: &'a [CellSummary],
    pub(crate) repeat: usize,
    pub(crate) idle: Option<&'a IdleBaseline>,
    pub(crate) psi_supported: bool,
    pub(crate) lease: &'a LeaseEvidence,
}

pub(crate) fn evaluate_gate_g0(
    inputs: &GateInputs<'_>,
) -> (String, Vec<CriterionOutcome>, Vec<String>) {
    let coverage = evaluate_matrix_coverage(inputs);
    let incomplete_matrix = coverage.status == GateStatus::Incomplete;
    let criteria = vec![
        coverage,
        evaluate_b2_zero_false_failures(inputs),
        evaluate_false_failure_reduction(inputs),
        evaluate_probe_p95_vs_b0(inputs),
        evaluate_probe_p95_vs_idle(inputs),
        evaluate_w1_makespan(inputs),
        evaluate_w2_makespan(inputs),
        evaluate_psi_full(inputs),
        evaluate_lease_provenance(inputs.lease),
    ];
    let verdict = if incomplete_matrix {
        "INCOMPLETE".to_string()
    } else {
        gate_verdict(&criteria)
    };
    let mut notes = comparison_notes(inputs);
    let not_pass: Vec<&str> = criteria
        .iter()
        .filter(|c| c.status != GateStatus::Pass)
        .map(|c| c.id)
        .collect();
    if not_pass.is_empty() {
        notes.push("all measured G0 requirements satisfied".to_string());
    } else {
        notes.push(format!(
            "verdict {verdict}: non-passing requirements -> {}",
            not_pass.join(", ")
        ));
    }
    (verdict, criteria, notes)
}

fn gate_verdict(criteria: &[CriterionOutcome]) -> String {
    if criteria.is_empty() || criteria.iter().any(|c| c.status == GateStatus::Fail) {
        "FAIL".to_string()
    } else if criteria.iter().any(|c| c.status == GateStatus::Incomplete) {
        "INCOMPLETE".to_string()
    } else {
        "PASS".to_string()
    }
}

fn comparison_notes(inputs: &GateInputs<'_>) -> Vec<String> {
    let mut notes = Vec::new();
    if let (Some(b0_w2), Some(b1_w2), Some(b2_w2)) = (
        find_cell(
            inputs.cells,
            WorkloadId::W2HeavyBurst,
            Baseline::B0Unmanaged,
        ),
        find_cell(inputs.cells, WorkloadId::W2HeavyBurst, Baseline::B1StaticJ2),
        find_cell(
            inputs.cells,
            WorkloadId::W2HeavyBurst,
            Baseline::B2Tinycorgi,
        ),
    ) {
        notes.push(format!(
            "W2 min MemAvailable: B0={} MB vs B1={} MB vs B2={} MB; probe p95: B0={:.2}ms B1={:.2}ms B2={:.2}ms",
            b0_w2.min_mem_available_mb,
            b1_w2.min_mem_available_mb,
            b2_w2.min_mem_available_mb,
            b0_w2.median_probe_p95_ms,
            b1_w2.median_probe_p95_ms,
            b2_w2.median_probe_p95_ms
        ));
    }
    if let (Some(b0_w3), Some(b1_w3), Some(b2_w3)) = (
        find_cell(
            inputs.cells,
            WorkloadId::W3MixedPriority,
            Baseline::B0Unmanaged,
        ),
        find_cell(
            inputs.cells,
            WorkloadId::W3MixedPriority,
            Baseline::B1StaticJ2,
        ),
        find_cell(
            inputs.cells,
            WorkloadId::W3MixedPriority,
            Baseline::B2Tinycorgi,
        ),
    ) {
        notes.push(format!(
            "W3 interactive job latency: B0={:?}ms vs B1={:?}ms vs B2={:?}ms",
            b0_w3.median_interactive_ms, b1_w3.median_interactive_ms, b2_w3.median_interactive_ms
        ));
    }
    if let Some(idle) = inputs.idle {
        notes.push(format!(
            "idle probe baseline: p50={:.2}ms p95={:.2}ms p99={:.2}ms over {} samples",
            idle.p50_ms, idle.p95_ms, idle.p99_ms, idle.samples
        ));
    }
    notes
}

fn missing_cell_note(workload: WorkloadId, baseline: Baseline) -> String {
    format!("missing {} / {} cell", workload.label(), baseline.label())
}

fn evaluate_matrix_coverage(inputs: &GateInputs<'_>) -> CriterionOutcome {
    const ID: &str = "G0-0.complete_matrix";
    const REQUIREMENT: &str =
        "full W1/W2/W3 x B0/B1/B2 matrix with repeat >= 3 and an idle probe baseline";

    let mut gaps = Vec::new();
    for workload in G0_WORKLOADS {
        for baseline in G0_BASELINES {
            match find_cell(inputs.cells, workload, baseline) {
                None => gaps.push(missing_cell_note(workload, baseline)),
                Some(cell) if cell.runs < inputs.repeat.max(G0_REQUIRED_REPEAT) => {
                    gaps.push(format!(
                        "{} / {}: {} eligible run(s), need {}",
                        workload.label(),
                        baseline.label(),
                        cell.runs,
                        inputs.repeat.max(G0_REQUIRED_REPEAT),
                    ));
                }
                Some(_) => {}
            }
        }
    }
    if inputs.repeat < G0_REQUIRED_REPEAT {
        gaps.push(format!(
            "repeat={} < {G0_REQUIRED_REPEAT} repetitions",
            inputs.repeat
        ));
    }
    if inputs.idle.is_none() {
        gaps.push("idle probe baseline absent".to_string());
    }

    let (status, measurement) = if gaps.is_empty() {
        (
            GateStatus::Pass,
            format!(
                "{} cells x {} repeat(s), idle baseline recorded",
                inputs.cells.len(),
                inputs.repeat
            ),
        )
    } else {
        (GateStatus::Incomplete, gaps.join("; "))
    };

    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn evaluate_b2_zero_false_failures(inputs: &GateInputs<'_>) -> CriterionOutcome {
    const ID: &str = "G0-1a.b2_zero_false_failures";
    const REQUIREMENT: &str = "B2 false-failure rate 0% in W1 and W3";

    let mut parts = Vec::new();
    let mut missing = Vec::new();
    let mut failures = 0u32;
    for workload in [WorkloadId::W1Light, WorkloadId::W3MixedPriority] {
        match find_cell(inputs.cells, workload, Baseline::B2Tinycorgi) {
            Some(cell) => {
                failures = failures.saturating_add(cell.total_failures);
                parts.push(format!(
                    "{}={} failure(s) over {} run(s)",
                    workload.label(),
                    cell.total_failures,
                    cell.runs
                ));
            }
            None => missing.push(missing_cell_note(workload, Baseline::B2Tinycorgi)),
        }
    }

    let status = matrix_criterion_status(failures > 0, missing.is_empty());
    parts.extend(missing);
    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement: parts.join("; "),
        status,
    }
}

fn matrix_criterion_status(violated: bool, complete: bool) -> GateStatus {
    match (violated, complete) {
        (true, _) => GateStatus::Fail,
        (false, false) => GateStatus::Incomplete,
        (false, true) => GateStatus::Pass,
    }
}

/// Aggregate `(failed runs, runs)` for `workloads` in `baseline`, or `None` when a cell is absent.
fn aggregate_false_failures(
    cells: &[CellSummary],
    workloads: [WorkloadId; 2],
    baseline: Baseline,
) -> Option<(usize, usize)> {
    let mut failed = 0usize;
    let mut runs = 0usize;
    for workload in workloads {
        let cell = find_cell(cells, workload, baseline)?;
        failed = failed.saturating_add(cell.failed_runs);
        runs = runs.saturating_add(cell.runs);
    }
    (runs > 0).then_some((failed, runs))
}

fn rate_pct(failed: usize, runs: usize) -> f64 {
    if runs == 0 {
        return 0.0;
    }
    f64::from(u32::try_from(failed).unwrap_or(u32::MAX)) * 100.0
        / f64::from(u32::try_from(runs).unwrap_or(u32::MAX))
}

fn evaluate_false_failure_reduction(inputs: &GateInputs<'_>) -> CriterionOutcome {
    const ID: &str = "G0-1b.false_failure_reduction_vs_b0";
    const REQUIREMENT: &str = "B2 false-failure rate at least 80% below B0 (W1 + W3)";

    let scenarios = [WorkloadId::W1Light, WorkloadId::W3MixedPriority];
    let (Some((b0_failed, b0_runs)), Some((b2_failed, b2_runs))) = (
        aggregate_false_failures(inputs.cells, scenarios, Baseline::B0Unmanaged),
        aggregate_false_failures(inputs.cells, scenarios, Baseline::B2Tinycorgi),
    ) else {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "missing W1/W3 cell(s) for B0 or B2".to_string(),
            status: GateStatus::Incomplete,
        };
    };

    let b0_rate = rate_pct(b0_failed, b0_runs);
    let b2_rate = rate_pct(b2_failed, b2_runs);
    let measurement = format!(
        "B0 {b0_failed}/{b0_runs} failed runs ({b0_rate:.1}%); B2 {b2_failed}/{b2_runs} failed runs ({b2_rate:.1}%); threshold B2 rate <= {:.1}% of B0 rate",
        (1.0 - G0_FALSE_FAILURE_REDUCTION) * 100.0
    );

    let status = if b0_failed == 0 {
        // No-failure B0 data cannot demonstrate a relative reduction; this is absent comparative
        // evidence, not a satisfied requirement.
        GateStatus::Incomplete
    } else if b2_rate <= b0_rate * (1.0 - G0_FALSE_FAILURE_REDUCTION) {
        GateStatus::Pass
    } else {
        GateStatus::Fail
    };

    let measurement = if b0_failed == 0 {
        format!("{measurement}; B0 recorded 0 failed runs so comparative evidence is absent")
    } else {
        measurement
    };

    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn evaluate_probe_p95_vs_b0(inputs: &GateInputs<'_>) -> CriterionOutcome {
    const ID: &str = "G0-2a.probe_p95_vs_b0";
    const REQUIREMENT: &str = "B2 interactive probe p95 at least 3x lower than B0";

    let mut parts = Vec::new();
    let mut missing = Vec::new();
    let mut violated = false;
    for workload in G0_WORKLOADS {
        let (Some(b0), Some(b2)) = (
            find_cell(inputs.cells, workload, Baseline::B0Unmanaged),
            find_cell(inputs.cells, workload, Baseline::B2Tinycorgi),
        ) else {
            missing.push(workload.label());
            continue;
        };
        let b0_p95 = b0.median_probe_p95_ms;
        let b2_p95 = b2.median_probe_p95_ms;
        if b0_p95 <= 0.0 || b2_p95 <= 0.0 {
            missing.push(workload.label());
            continue;
        }
        let ratio = b0_p95 / b2_p95.max(f64::EPSILON);
        parts.push(format!(
            "{}: B0={b0_p95:.2}ms B2={b2_p95:.2}ms ({ratio:.2}x)",
            workload.label()
        ));
        if b2_p95 > b0_p95 * G0_INTERACTIVE_MAX_B0_RATIO {
            violated = true;
        }
    }

    let status = matrix_criterion_status(violated, missing.is_empty());
    if !missing.is_empty() {
        parts.push(format!(
            "missing or empty probe data for: {}",
            missing.join(", ")
        ));
    }
    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement: parts.join("; "),
        status,
    }
}

fn evaluate_probe_p95_vs_idle(inputs: &GateInputs<'_>) -> CriterionOutcome {
    const ID: &str = "G0-2b.probe_p95_vs_idle";
    const REQUIREMENT: &str = "B2 interactive probe p95 <= 2.5x idle baseline p95";

    let Some(idle) = inputs.idle else {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "idle probe baseline absent".to_string(),
            status: GateStatus::Incomplete,
        };
    };
    if idle.p95_ms <= 0.0 || idle.samples == 0 {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "idle probe baseline recorded no samples".to_string(),
            status: GateStatus::Incomplete,
        };
    }

    let ceiling = idle.p95_ms * G0_INTERACTIVE_MAX_IDLE_FACTOR;
    let mut parts = Vec::new();
    let mut missing = Vec::new();
    let mut violated = false;
    for workload in G0_WORKLOADS {
        let Some(b2) = find_cell(inputs.cells, workload, Baseline::B2Tinycorgi) else {
            missing.push(workload.label());
            continue;
        };
        if b2.median_probe_p95_ms <= 0.0 {
            missing.push(workload.label());
            continue;
        }
        parts.push(format!(
            "{}: B2={:.2}ms (ceiling {ceiling:.2}ms)",
            workload.label(),
            b2.median_probe_p95_ms
        ));
        if b2.median_probe_p95_ms > ceiling {
            violated = true;
        }
    }

    let status = matrix_criterion_status(violated, missing.is_empty());
    if !missing.is_empty() {
        parts.push(format!("missing B2 probe data for: {}", missing.join(", ")));
    }
    let measurement = format!("idle p95={:.2}ms; {}", idle.p95_ms, parts.join("; "));

    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn evaluate_makespan_ratio(
    inputs: &GateInputs<'_>,
    workload: WorkloadId,
    permille: u128,
    id: &'static str,
    requirement: &'static str,
) -> CriterionOutcome {
    let (Some(b1), Some(b2)) = (
        find_cell(inputs.cells, workload, Baseline::B1StaticJ2),
        find_cell(inputs.cells, workload, Baseline::B2Tinycorgi),
    ) else {
        return CriterionOutcome {
            id,
            requirement,
            measurement: format!(
                "{} and/or {} missing",
                missing_cell_note(workload, Baseline::B1StaticJ2),
                missing_cell_note(workload, Baseline::B2Tinycorgi)
            ),
            status: GateStatus::Incomplete,
        };
    };
    let (Some(b1_ms), Some(b2_ms)) = (
        b1.median_makespan_ms.filter(|&ms| ms > 0),
        b2.median_makespan_ms.filter(|&ms| ms > 0),
    ) else {
        return CriterionOutcome {
            id,
            requirement,
            measurement: format!(
                "{} lacks successful makespan for every eligible run (B1={:?}, B2={:?} ms)",
                workload.label(),
                b1.median_makespan_ms,
                b2.median_makespan_ms
            ),
            status: GateStatus::Incomplete,
        };
    };

    let ratio = f64::from(u32::try_from(b2_ms).unwrap_or(u32::MAX))
        / f64::from(u32::try_from(b1_ms).unwrap_or(u32::MAX));
    let satisfied = u128::from(b2_ms) * 1000 <= u128::from(b1_ms) * permille;
    let measurement = format!(
        "{} median makespan B2={b2_ms}ms vs B1={b1_ms}ms ({ratio:.3}x; threshold <= {:.3}x)",
        workload.label(),
        f64::from(u32::try_from(permille).unwrap_or(u32::MAX)) / 1000.0
    );

    CriterionOutcome {
        id,
        requirement,
        measurement,
        status: if satisfied {
            GateStatus::Pass
        } else {
            GateStatus::Fail
        },
    }
}

fn evaluate_w1_makespan(inputs: &GateInputs<'_>) -> CriterionOutcome {
    evaluate_makespan_ratio(
        inputs,
        WorkloadId::W1Light,
        G0_W1_MAKESPAN_PERMILLE_B2_OVER_B1,
        "G0-3a.w1_makespan_vs_b1",
        "W1 effective makespan B2 <= 1.10x B1",
    )
}

fn evaluate_w2_makespan(inputs: &GateInputs<'_>) -> CriterionOutcome {
    evaluate_makespan_ratio(
        inputs,
        WorkloadId::W2HeavyBurst,
        G0_W2_MAKESPAN_PERMILLE_B2_OVER_B1,
        "G0-3b.w2_makespan_vs_b1",
        "W2 makespan at least 25% faster than B1 (B2 <= 0.75x B1)",
    )
}

fn evaluate_psi_full(inputs: &GateInputs<'_>) -> CriterionOutcome {
    const ID: &str = "G0-4.psi_full_avg10";
    const REQUIREMENT: &str = "B2 PSI memory.full avg10 stays below 5%";

    if !inputs.psi_supported {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "host exposes no PSI memory.full signal; not measurable".to_string(),
            status: GateStatus::Incomplete,
        };
    }

    let mut parts = Vec::new();
    let mut missing = Vec::new();
    let mut worst = 0.0f64;
    for workload in G0_WORKLOADS {
        let Some(b2) = find_cell(inputs.cells, workload, Baseline::B2Tinycorgi) else {
            missing.push(workload.label());
            continue;
        };
        worst = worst.max(b2.max_psi_full_avg10);
        parts.push(format!(
            "{}={:.2}%",
            workload.label(),
            b2.max_psi_full_avg10
        ));
    }

    let status = matrix_criterion_status(worst >= G0_MAX_PSI_FULL_AVG10, missing.is_empty());
    if !missing.is_empty() {
        parts.push(format!("missing B2 cell(s) for: {}", missing.join(", ")));
    }
    let measurement = parts.join("; ");

    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn evaluate_lease_provenance(lease: &LeaseEvidence) -> CriterionOutcome {
    const ID: &str = "G0-5.b2_lease_provenance";
    const REQUIREMENT: &str =
        "every B2 job ran under a daemon-granted lease in an isolated fail-closed sandbox";

    let measurement = format!(
        "probe lease={:?} exit={:?}; workload lease records {}/{}; distinct ids={}; fail-closed policy set",
        lease.probe_lease_id,
        lease.probe_exit_code,
        lease.workload_lease_records,
        lease.expected_workload_lease_records,
        lease.distinct_lease_ids
    );

    let status = if lease.probe_lease_id.is_none() || lease.expected_workload_lease_records == 0 {
        GateStatus::Incomplete
    } else if !lease.verified {
        GateStatus::Fail
    } else {
        GateStatus::Pass
    };

    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn find_cell(
    cells: &[CellSummary],
    workload: WorkloadId,
    baseline: Baseline,
) -> Option<&CellSummary> {
    cells
        .iter()
        .find(|c| c.workload == workload.label() && c.baseline == baseline.label())
}

fn print_report_table(report: &BenchmarkReport) {
    println!(
        "\ntinycorgi M0 Benchmark Report ({}, level={}, {} MB RAM, {} cores, suite={}, repeat={})",
        report.os_family,
        report.containment_level,
        report.host_total_mb,
        report.host_logical_cores,
        report.suite,
        report.repeat
    );
    println!(
        "{:<24} {:<14} {:>10} {:>11} {:>10} {:>11} {:>9} {:>8} {:>7}",
        "Workload",
        "Baseline",
        "Makespan",
        "Interactive",
        "ProbeP95",
        "MinAvailMB",
        "PsiSome",
        "Failures",
        "FailRuns"
    );
    for c in &report.cells {
        let inter = c
            .median_interactive_ms
            .map_or_else(|| "-".to_string(), |ms| format!("{ms}ms"));
        println!(
            "{:<24} {:<14} {:>10} {:>11} {:>8.2}ms {:>11} {:>8.2} {:>8} {:>7}/{}",
            c.workload,
            c.baseline,
            c.median_makespan_ms
                .map_or_else(|| "-".to_string(), |ms| format!("{ms}ms")),
            inter,
            c.median_probe_p95_ms,
            c.min_mem_available_mb,
            c.max_psi_some_avg10,
            c.total_failures,
            c.failed_runs,
            c.runs
        );
    }

    if let Some(idle) = &report.idle_baseline {
        println!(
            "\nIdle probe baseline: p50={:.2}ms p95={:.2}ms p99={:.2}ms over {} samples / {}ms",
            idle.p50_ms, idle.p95_ms, idle.p99_ms, idle.samples, idle.window_ms
        );
    }
    println!(
        "Lease evidence: verified={} probe_lease={:?} workload_records={}/{}",
        report.lease_evidence.verified,
        report.lease_evidence.probe_lease_id,
        report.lease_evidence.workload_lease_records,
        report.lease_evidence.expected_workload_lease_records
    );

    println!("\nG0 criteria:");
    for criterion in &report.criteria {
        println!(
            "  [{:?}] {} — {}",
            criterion.status, criterion.requirement, criterion.measurement
        );
    }

    println!("\nSynthetic scenario notes:");
    for note in &report.scenario_notes {
        println!("  * {note}");
    }

    println!("\nGate G0 Verdict: {}", report.gate_g0_verdict);
    for note in &report.gate_g0_notes {
        println!("  - {note}");
    }
}

pub(crate) fn percentile_f64(samples: &[f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let idx = (((sorted.len() - 1) as f64) * p).ceil() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::{
        Baseline, CellSummary, G0_BASELINES, G0_REQUIRED_REPEAT, G0_WORKLOADS, GateInputs,
        GateStatus, IdleBaseline, LeaseEvidence, WorkloadId, evaluate_gate_g0, parse_worker_count,
        percentile_f64, synthetic_worker_count,
    };

    fn cell(
        workload: WorkloadId,
        baseline: Baseline,
        makespan_ms: u64,
        probe_p95_ms: f64,
        psi_full_avg10: f64,
        failed_runs: usize,
        runs: usize,
    ) -> CellSummary {
        let total_failures = u32::try_from(failed_runs).unwrap_or(u32::MAX);
        let failed = f64::from(total_failures);
        let total = f64::from(u32::try_from(runs).unwrap_or(u32::MAX));
        CellSummary {
            workload: workload.label().to_string(),
            baseline: baseline.label().to_string(),
            runs,
            failed_runs,
            false_failure_rate_pct: if runs == 0 {
                0.0
            } else {
                failed * 100.0 / total
            },
            median_makespan_ms: Some(makespan_ms),
            median_interactive_ms: None,
            median_probe_p95_ms: probe_p95_ms,
            median_probe_p99_ms: probe_p95_ms,
            worst_probe_p99_ms: probe_p95_ms,
            min_mem_available_mb: 4096,
            max_psi_some_avg10: 1.0,
            max_psi_full_avg10: psi_full_avg10,
            total_failures,
            iterations: Vec::new(),
        }
    }

    fn idle_baseline(p95_ms: f64) -> IdleBaseline {
        IdleBaseline {
            window_ms: 3000,
            samples: 150,
            p50_ms: p95_ms * 0.6,
            p95_ms,
            p99_ms: p95_ms * 1.5,
        }
    }

    fn lease_evidence(records: usize, expected: usize) -> LeaseEvidence {
        LeaseEvidence {
            isolated_host_config: "<bench tempdir>/bench_host_config.toml".to_string(),
            fail_closed_policy: "on_daemon_unavailable = fail".to_string(),
            isolated_socket: "<bench tempdir>/bench_daemon/sock".to_string(),
            isolated_db: "<bench tempdir>/bench_history.sqlite".to_string(),
            linux_slice: "tinycorgi_bench_fixture".to_string(),
            daemon_args: vec!["daemon".to_string()],
            probe_lease_id: Some("lease-probe-0001".to_string()),
            probe_exit_code: Some(0),
            probe_stderr: String::new(),
            workload_lease_records: records,
            distinct_lease_ids: records,
            expected_workload_lease_records: expected,
            verified: records == expected,
            notes: Vec::new(),
        }
    }

    fn status_of<'a>(criteria: &'a [super::CriterionOutcome], id: &str) -> &'a GateStatus {
        &criteria
            .iter()
            .find(|c| c.id == id)
            .unwrap_or_else(|| panic!("criterion {id} missing"))
            .status
    }

    /// Cells transcribed from `EV-009` (`W1`: B2 `2117ms` vs B1 `1782ms`; `W2`: B2 `9397ms` vs B1
    /// `7192ms`; B2 probe p99 `0.28ms` vs B0 `6.01ms`; B2 PSI full `1.50%`; `0` failures everywhere).
    fn ev009_like_cells() -> Vec<CellSummary> {
        let runs = G0_REQUIRED_REPEAT;
        vec![
            cell(
                WorkloadId::W1Light,
                Baseline::B0Unmanaged,
                2534,
                6.01,
                4.28,
                0,
                runs,
            ),
            cell(
                WorkloadId::W1Light,
                Baseline::B1StaticJ2,
                1782,
                2.10,
                1.20,
                0,
                runs,
            ),
            cell(
                WorkloadId::W1Light,
                Baseline::B2Tinycorgi,
                2117,
                0.28,
                0.90,
                0,
                runs,
            ),
            cell(
                WorkloadId::W2HeavyBurst,
                Baseline::B0Unmanaged,
                7963,
                6.01,
                4.28,
                0,
                runs,
            ),
            cell(
                WorkloadId::W2HeavyBurst,
                Baseline::B1StaticJ2,
                7192,
                2.40,
                1.60,
                0,
                runs,
            ),
            cell(
                WorkloadId::W2HeavyBurst,
                Baseline::B2Tinycorgi,
                9397,
                0.39,
                1.50,
                0,
                runs,
            ),
            cell(
                WorkloadId::W3MixedPriority,
                Baseline::B0Unmanaged,
                4634,
                6.01,
                3.90,
                0,
                runs,
            ),
            cell(
                WorkloadId::W3MixedPriority,
                Baseline::B1StaticJ2,
                2468,
                2.20,
                1.40,
                0,
                runs,
            ),
            cell(
                WorkloadId::W3MixedPriority,
                Baseline::B2Tinycorgi,
                1956,
                0.31,
                1.10,
                0,
                runs,
            ),
        ]
    }

    fn consistent_pass_cells(runs: usize) -> Vec<CellSummary> {
        vec![
            cell(
                WorkloadId::W1Light,
                Baseline::B0Unmanaged,
                2600,
                6.00,
                4.20,
                2,
                runs,
            ),
            cell(
                WorkloadId::W1Light,
                Baseline::B1StaticJ2,
                1800,
                2.00,
                1.40,
                0,
                runs,
            ),
            cell(
                WorkloadId::W1Light,
                Baseline::B2Tinycorgi,
                1900,
                0.40,
                1.50,
                0,
                runs,
            ),
            cell(
                WorkloadId::W2HeavyBurst,
                Baseline::B0Unmanaged,
                9000,
                6.00,
                4.40,
                2,
                runs,
            ),
            cell(
                WorkloadId::W2HeavyBurst,
                Baseline::B1StaticJ2,
                8000,
                2.00,
                1.40,
                1,
                runs,
            ),
            cell(
                WorkloadId::W2HeavyBurst,
                Baseline::B2Tinycorgi,
                5600,
                0.40,
                1.50,
                0,
                runs,
            ),
            cell(
                WorkloadId::W3MixedPriority,
                Baseline::B0Unmanaged,
                4600,
                6.00,
                4.10,
                1,
                runs,
            ),
            cell(
                WorkloadId::W3MixedPriority,
                Baseline::B1StaticJ2,
                2500,
                2.00,
                1.40,
                0,
                runs,
            ),
            cell(
                WorkloadId::W3MixedPriority,
                Baseline::B2Tinycorgi,
                1950,
                0.45,
                1.20,
                0,
                runs,
            ),
        ]
    }

    #[test]
    fn managed_pytest_without_xdist_flag_runs_serially() {
        assert_eq!(synthetic_worker_count("pytest", &[], 4, true), 1);
        assert_eq!(synthetic_worker_count("pytest", &[], 4, false), 4);
        let args = vec!["-n".into(), "2".into()];
        assert_eq!(synthetic_worker_count("pytest", &args, 4, true), 2);
    }

    #[test]
    fn parses_shaped_worker_flags_across_runners() {
        assert_eq!(
            parse_worker_count("cargo", &["test".into(), "-j".into(), "3".into()]),
            Some(3)
        );
        assert_eq!(
            parse_worker_count("pytest", &["tests/".into(), "-n".into(), "2".into()]),
            Some(2)
        );
        assert_eq!(
            parse_worker_count("vitest", &["run".into(), "--maxWorkers".into(), "4".into()]),
            Some(4)
        );
    }

    #[test]
    fn percentile_computes_tail_correctly() {
        let vals = vec![1.0, 2.0, 3.0, 4.0, 100.0];
        assert!((percentile_f64(&vals, 0.50) - 3.0).abs() < 1e-6);
        assert!((percentile_f64(&vals, 0.99) - 100.0).abs() < 1e-6);
    }

    #[test]
    fn percentile_computes_probe_p95() {
        let vals: Vec<f64> = (1..=20).map(f64::from).collect();
        assert!((percentile_f64(&vals, 0.95) - 20.0).abs() < 1e-6);
        assert!(percentile_f64(&vals, 0.95) > percentile_f64(&vals, 0.50));
        assert!(percentile_f64(&vals, 0.95) <= percentile_f64(&vals, 0.99));
        assert!(percentile_f64(&[], 0.95).abs() < f64::EPSILON);
    }

    #[test]
    fn gate_g0_fails_ev009_like_makespan_shortfall() {
        let cells = ev009_like_cells();
        let idle = idle_baseline(0.20);
        let lease = lease_evidence(39, 39);
        let (verdict, criteria, notes) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: true,
            lease: &lease,
        });

        assert_eq!(
            verdict, "FAIL",
            "EV-009-like data must not be reported PASS"
        );
        assert_eq!(
            status_of(&criteria, "G0-3a.w1_makespan_vs_b1"),
            &GateStatus::Fail
        );
        assert_eq!(
            status_of(&criteria, "G0-3b.w2_makespan_vs_b1"),
            &GateStatus::Fail
        );
        // Zero-failure B2 data and a complete matrix do not rescue the gate on their own.
        assert_eq!(
            status_of(&criteria, "G0-1a.b2_zero_false_failures"),
            &GateStatus::Pass
        );
        assert_eq!(
            status_of(&criteria, "G0-0.complete_matrix"),
            &GateStatus::Pass
        );
        // B0 recorded no failures, so the >=80% reduction is absent evidence rather than a pass.
        assert_eq!(
            status_of(&criteria, "G0-1b.false_failure_reduction_vs_b0"),
            &GateStatus::Incomplete
        );
        assert!(notes.iter().any(|n| n.contains("G0-3a")));
    }

    #[test]
    fn gate_g0_passes_complete_matrix_with_lease_evidence() {
        let cells = consistent_pass_cells(G0_REQUIRED_REPEAT);
        let idle = idle_baseline(0.25);
        let lease = lease_evidence(39, 39);
        let (verdict, criteria, notes) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: true,
            lease: &lease,
        });

        assert_eq!(verdict, "PASS");
        assert_eq!(criteria.len(), 9);
        for criterion in &criteria {
            assert_eq!(
                criterion.status,
                GateStatus::Pass,
                "{} was {:?}: {}",
                criterion.id,
                criterion.status,
                criterion.measurement
            );
        }
        assert!(
            notes
                .iter()
                .any(|n| n.contains("all measured G0 requirements"))
        );
    }

    #[test]
    fn gate_g0_marks_partial_suite_incomplete() {
        let cells: Vec<CellSummary> = consistent_pass_cells(G0_REQUIRED_REPEAT)
            .into_iter()
            .filter(|c| c.workload == WorkloadId::W1Light.label())
            .collect();
        let idle = idle_baseline(0.25);
        let lease = lease_evidence(6, 6);
        let (verdict, criteria, _notes) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: true,
            lease: &lease,
        });

        assert_eq!(verdict, "INCOMPLETE");
        assert_eq!(
            status_of(&criteria, "G0-0.complete_matrix"),
            &GateStatus::Incomplete
        );
        assert_eq!(
            status_of(&criteria, "G0-3b.w2_makespan_vs_b1"),
            &GateStatus::Incomplete
        );
        assert!(criteria.iter().all(|c| c.status != GateStatus::Fail));
    }

    #[test]
    fn gate_g0_marks_insufficient_repeats_incomplete() {
        let cells = consistent_pass_cells(1);
        let idle = idle_baseline(0.25);
        let lease = lease_evidence(13, 13);
        let (verdict, criteria, _notes) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: 1,
            idle: Some(&idle),
            psi_supported: true,
            lease: &lease,
        });

        assert_eq!(verdict, "INCOMPLETE");
        assert_eq!(
            status_of(&criteria, "G0-0.complete_matrix"),
            &GateStatus::Incomplete
        );
    }

    #[test]
    fn gate_g0_requires_enough_eligible_runs_per_cell() {
        let mut cells = consistent_pass_cells(G0_REQUIRED_REPEAT);
        cells[0].runs -= 1;
        let (verdict, criteria, _) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle_baseline(0.25)),
            psi_supported: true,
            lease: &lease_evidence(39, 39),
        });
        assert_eq!(verdict, "INCOMPLETE");
        assert_eq!(
            status_of(&criteria, "G0-0.complete_matrix"),
            &GateStatus::Incomplete
        );
    }

    #[test]
    fn gate_g0_requires_lease_provenance() {
        let cells = consistent_pass_cells(G0_REQUIRED_REPEAT);
        let idle = idle_baseline(0.25);

        let mut missing_probe = lease_evidence(39, 39);
        missing_probe.probe_lease_id = None;
        missing_probe.verified = false;
        let (incomplete_verdict, incomplete_criteria, _) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: true,
            lease: &missing_probe,
        });
        assert_eq!(incomplete_verdict, "INCOMPLETE");
        assert_eq!(
            status_of(&incomplete_criteria, "G0-5.b2_lease_provenance"),
            &GateStatus::Incomplete
        );

        let short_records = lease_evidence(38, 39);
        let (fail_verdict, fail_criteria, _) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: true,
            lease: &short_records,
        });
        assert_eq!(fail_verdict, "FAIL");
        assert_eq!(
            status_of(&fail_criteria, "G0-5.b2_lease_provenance"),
            &GateStatus::Fail
        );
    }

    #[test]
    fn gate_g0_marks_absent_psi_signal_incomplete() {
        let cells = consistent_pass_cells(G0_REQUIRED_REPEAT);
        let idle = idle_baseline(0.25);
        let lease = lease_evidence(39, 39);
        let (verdict, criteria, _) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: false,
            lease: &lease,
        });
        assert_eq!(verdict, "INCOMPLETE");
        assert_eq!(
            status_of(&criteria, "G0-4.psi_full_avg10"),
            &GateStatus::Incomplete
        );
    }

    #[test]
    fn report_json_preserves_per_run_records_and_provenance() {
        let idle = idle_baseline(0.25);
        let lease = lease_evidence(39, 39);
        let cells = consistent_pass_cells(G0_REQUIRED_REPEAT);
        let (verdict, criteria, notes) = evaluate_gate_g0(&GateInputs {
            cells: &cells,
            repeat: G0_REQUIRED_REPEAT,
            idle: Some(&idle),
            psi_supported: true,
            lease: &lease,
        });
        let report = super::BenchmarkReport {
            host_total_mb: 11964,
            host_logical_cores: 4,
            os_family: "wsl2".to_string(),
            containment_level: "L3 Contain".to_string(),
            suite: "all".to_string(),
            baselines: vec![
                Baseline::B0Unmanaged.label().to_string(),
                Baseline::B1StaticJ2.label().to_string(),
                Baseline::B2Tinycorgi.label().to_string(),
            ],
            repeat: G0_REQUIRED_REPEAT,
            psi_supported: true,
            probe_protocol: super::probe_protocol(),
            idle_baseline: Some(idle),
            lease_evidence: lease,
            cells,
            criteria,
            scenario_notes: super::scenario_divergence_notes(),
            gate_g0_verdict: verdict,
            gate_g0_notes: notes,
        };

        let json = serde_json::to_value(&report).expect("report must serialize");
        assert_eq!(json["gate_g0_verdict"], serde_json::json!("PASS"));
        assert_eq!(json["idle_baseline"]["samples"], serde_json::json!(150));
        assert_eq!(json["lease_evidence"]["verified"], serde_json::json!(true));
        assert!(json["lease_evidence"]["fail_closed_policy"].is_string());
        assert!(json["probe_protocol"]["diverges_from_docs"].is_array());
        assert!(json["scenario_notes"].is_array());
        assert_eq!(json["criteria"].as_array().map(Vec::len), Some(9));
        assert_eq!(json["baselines"].as_array().map(Vec::len), Some(3));
        let first_cell = &json["cells"][0];
        assert!(first_cell["iterations"].is_array());
        assert!(first_cell["false_failure_rate_pct"].is_number());
        assert!(first_cell["median_probe_p95_ms"].is_number());
    }

    #[test]
    fn gate_covers_every_g0_workload_and_baseline_pair() {
        for workload in G0_WORKLOADS {
            for baseline in G0_BASELINES {
                let cells = vec![cell(workload, baseline, 1000, 1.0, 1.0, 0, 3)];
                let (verdict, criteria, _) = evaluate_gate_g0(&GateInputs {
                    cells: &cells,
                    repeat: 3,
                    idle: None,
                    psi_supported: true,
                    lease: &lease_evidence(0, 0),
                });
                assert_eq!(verdict, "INCOMPLETE", "{workload:?}/{baseline:?}");
                assert_eq!(
                    status_of(&criteria, "G0-0.complete_matrix"),
                    &GateStatus::Incomplete
                );
            }
        }
    }
}
