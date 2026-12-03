//! Runner detection, explicit worker flag extraction (`INV-05`), and argument/env shaping (`INV-06`).
//!
//! Shaping is confined to a runner's own option region: additions are inserted before a `--`
//! separator so program-under-test arguments and test-binary runtime flags are never rewritten.
//! Runners with a safe environment control (Nextest, pytest-xdist) use the environment instead of
//! editing `argv`.

use std::collections::BTreeMap;
use std::path::Path;

/// Environment variables owned by the program-under-test that `tinycorgi` MUST NEVER set (`INV-06`).
pub const FORBIDDEN_ENV_VARS: &[&str] = &["RAYON_NUM_THREADS", "GOMAXPROCS", "NODE_OPTIONS"];

const PYTEST_TESTMON_XDIST_WARNING: &str = "[tinycorgi] warning: pytest-testmon with xdist requires --dist=loadfile or -n 0 to avoid .testmondata SQLite race conditions.";

/// Recognized test/build runner identity inferred from the command invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunnerKind {
    /// Rust `cargo` (`test`, `build`, `check`, `clippy`, etc.).
    Cargo,
    /// `cargo nextest` or `cargo-nextest`.
    Nextest,
    /// Python `pytest` (`pytest`, `python -m pytest`).
    Pytest,
    /// JavaScript/TypeScript `jest`.
    Jest,
    /// JavaScript/TypeScript `vitest`.
    Vitest,
    /// Go `go build`/`go test`/`go install`.
    Go,
    /// Any unrecognized command scheduled under `generic` baseline.
    Generic,
}

impl RunnerKind {
    /// Returns the canonical runner string used in [`tinycorgi_protocol::Fingerprint`].
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cargo => "cargo",
            Self::Nextest => "nextest",
            Self::Pytest => "pytest",
            Self::Jest => "jest",
            Self::Vitest => "vitest",
            Self::Go => "go",
            Self::Generic => "generic",
        }
    }
}

/// Parsed command metadata produced before requesting a daemon lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InspectedCommand {
    /// Classified runner family.
    pub runner: RunnerKind,
    /// Normalized subcommand (`test`, `build`, `run`, `exec`).
    pub subcommand: String,
    /// Caller-supplied worker count flag (`INV-05`), if explicitly present.
    pub explicit_workers: Option<u32>,
    /// Whether any caller worker control is present, including adaptive selectors such as
    /// `pytest -n auto` and serial toggles such as `-n 0` or `--runInBand`.
    pub worker_control_present: bool,
    /// Invocation is a query/help/version command that must not hold a runner lease.
    pub passthrough: bool,
    /// Index prefix count consumed as wrapper prefix (e.g. `2` for `python3 -m pytest`).
    pub invocation_args_offset: usize,
}

/// Optional runtime runner capabilities controlling safe flag injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdapterCapabilities {
    /// Whether `pytest-xdist` (`-n <workers>`) is available for `pytest` invocations.
    pub pytest_xdist_available: bool,
}

impl Default for AdapterCapabilities {
    fn default() -> Self {
        Self {
            pytest_xdist_available: true,
        }
    }
}

/// Shaped arguments and safe environment overrides produced by a runner adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShapedCommand {
    /// Final argument vector for the target executable (without `argv[0]`).
    pub args: Vec<String>,
    /// Environment variable overrides applied cleanly on top of the inherited environment.
    pub env_overrides: BTreeMap<String, String>,
    /// Diagnostics the caller must print to `stderr` before spawning (one line per entry).
    pub warnings: Vec<String>,
}

/// Classifies `program` + `args` and extracts any explicit caller worker count (`INV-05`).
///
/// Reads worker-control variables from the current process environment.
#[must_use]
pub fn inspect_command(program: &Path, args: &[String]) -> InspectedCommand {
    inspect_command_with_env(program, args, &|name| std::env::var(name).ok())
}

/// Classifies `program` + `args` using `env` as the inherited environment lookup.
///
/// Keeping the environment injectable makes explicit worker precedence (`INV-05`) deterministic
/// in contract tests.
#[must_use]
pub fn inspect_command_with_env(
    program: &Path,
    args: &[String],
    env: &dyn Fn(&str) -> Option<String>,
) -> InspectedCommand {
    let bin_name = executable_stem(program);
    match bin_name.as_str() {
        "cargo" => inspect_cargo(args, env),
        "cargo-nextest" | "nextest" => inspect_nextest(args, env),
        "pytest" | "py.test" => inspect_pytest(args, 0),
        "jest" => inspect_jest(args),
        "vitest" => inspect_vitest(args),
        "go" => inspect_go(args, env),
        _ if is_python_binary(&bin_name)
            && args.len() >= 2
            && args[0] == "-m"
            && args[1] == "pytest" =>
        {
            inspect_pytest(&args[2..], 2)
        }
        _ => InspectedCommand {
            runner: RunnerKind::Generic,
            subcommand: first_positional(args, "exec"),
            explicit_workers: None,
            worker_control_present: false,
            passthrough: false,
            invocation_args_offset: 0,
        },
    }
}

/// Shapes `args` and safe runner environment overrides for `workers`, strictly honoring
/// [`InspectedCommand::worker_control_present`] (`INV-05`) and never touching
/// [`FORBIDDEN_ENV_VARS`] (`INV-06`).
#[must_use]
pub fn shape_command(
    inspected: &InspectedCommand,
    original_args: &[String],
    workers: u32,
    lease_id: &str,
    caps: AdapterCapabilities,
) -> ShapedCommand {
    let effective_workers = workers.max(1);
    let mut env_overrides = BTreeMap::new();
    env_overrides.insert("TINYCORGI_LEASE".to_string(), lease_id.to_string());
    env_overrides.insert(
        "TINYCORGI_WORKERS".to_string(),
        effective_workers.to_string(),
    );
    let mut warnings = Vec::new();

    let args = if inspected.worker_control_present {
        match inspected.runner {
            // `pytest -n auto` is an explicit selector but still needs a lease-bounded count.
            RunnerKind::Pytest => shape_pytest_args(
                original_args,
                effective_workers,
                caps.pytest_xdist_available,
                &mut env_overrides,
                &mut warnings,
            ),
            _ => original_args.to_vec(),
        }
    } else {
        match inspected.runner {
            RunnerKind::Cargo => shape_cargo_args(
                original_args,
                &inspected.subcommand,
                effective_workers,
                &mut env_overrides,
            ),
            RunnerKind::Nextest => shape_nextest_args(
                original_args,
                &inspected.subcommand,
                effective_workers,
                &mut env_overrides,
            ),
            RunnerKind::Pytest => shape_pytest_args(
                original_args,
                effective_workers,
                caps.pytest_xdist_available,
                &mut env_overrides,
                &mut warnings,
            ),
            RunnerKind::Jest => shape_jest_args(original_args, effective_workers),
            RunnerKind::Vitest => shape_vitest_args(original_args, effective_workers),
            RunnerKind::Go => {
                shape_go_args(original_args, &inspected.subcommand, effective_workers)
            }
            RunnerKind::Generic => original_args.to_vec(),
        }
    };

    debug_assert!(
        FORBIDDEN_ENV_VARS
            .iter()
            .all(|k| !env_overrides.contains_key(*k)),
        "INV-06 violated: forbidden env var injected"
    );

    ShapedCommand {
        args,
        env_overrides,
        warnings,
    }
}

/// Probes whether `pytest-xdist` is importable in the environment associated with `program`.
#[must_use]
pub fn probe_pytest_xdist_available(program: &Path) -> bool {
    let bin_name = executable_stem(program);

    let probe_cmd = if is_python_binary(&bin_name) {
        std::process::Command::new(program)
            .args(["-c", "import xdist"])
            .output()
    } else {
        std::process::Command::new(program)
            .args(["--help"])
            .output()
    };

    let Ok(out) = probe_cmd else {
        return false;
    };
    if is_python_binary(&bin_name) {
        return out.status.success();
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    stdout.contains("--numprocesses") || stderr.contains("--numprocesses")
}

/// Returns a normalized executable name without a Windows launcher suffix.
fn executable_stem(program: &Path) -> String {
    let raw = program.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let lower = raw.to_ascii_lowercase();
    for suffix in [".exe", ".cmd", ".bat", ".com"] {
        if let Some(stem) = lower.strip_suffix(suffix) {
            return stem.to_string();
        }
    }
    lower
}

fn is_python_binary(bin_name: &str) -> bool {
    bin_name == "python" || bin_name == "python3" || bin_name.starts_with("python3.")
}

fn inspect_cargo(args: &[String], env: &dyn Fn(&str) -> Option<String>) -> InspectedCommand {
    let subcommand_index = cargo_subcommand_index(args);
    let subcommand =
        subcommand_index.map_or_else(|| "default".to_string(), |index| args[index].clone());

    if subcommand == "nextest" {
        let nextest_subcommand = subcommand_index
            .and_then(|index| {
                before_separator(&args[index + 1..])
                    .iter()
                    .find(|arg| !arg.starts_with('-'))
                    .cloned()
            })
            .unwrap_or_else(|| "run".to_string());
        let (explicit_workers, worker_control_present) = nextest_worker_controls(args, env);
        let passthrough = query_flag(args)
            || matches!(
                nextest_subcommand.as_str(),
                "list" | "show-config" | "self" | "help"
            );
        return InspectedCommand {
            runner: RunnerKind::Nextest,
            subcommand: nextest_subcommand,
            explicit_workers,
            worker_control_present,
            passthrough,
            invocation_args_offset: 0,
        };
    }

    let (explicit_workers, worker_control_present) = cargo_worker_controls(args, &subcommand, env);
    let passthrough = query_flag(args)
        || matches!(
            subcommand.as_str(),
            "fmt"
                | "metadata"
                | "locate-project"
                | "pkgid"
                | "tree"
                | "clean"
                | "search"
                | "login"
                | "logout"
                | "help"
        );
    InspectedCommand {
        runner: RunnerKind::Cargo,
        subcommand,
        explicit_workers,
        worker_control_present,
        passthrough,
        invocation_args_offset: 0,
    }
}

fn inspect_nextest(args: &[String], env: &dyn Fn(&str) -> Option<String>) -> InspectedCommand {
    let subcommand = first_positional(args, "run");
    let (explicit_workers, worker_control_present) = nextest_worker_controls(args, env);
    let passthrough = query_flag(args)
        || matches!(
            subcommand.as_str(),
            "list" | "show-config" | "self" | "help"
        );
    InspectedCommand {
        runner: RunnerKind::Nextest,
        subcommand,
        explicit_workers,
        worker_control_present,
        passthrough,
        invocation_args_offset: 0,
    }
}

fn inspect_pytest(args: &[String], invocation_args_offset: usize) -> InspectedCommand {
    let control = pytest_worker_control(args);
    let passthrough = query_flag(args) || pytest_query_flag(args);
    InspectedCommand {
        runner: RunnerKind::Pytest,
        subcommand: "run".to_string(),
        explicit_workers: control.explicit_workers(),
        worker_control_present: control.present(),
        passthrough,
        invocation_args_offset,
    }
}

fn inspect_jest(args: &[String]) -> InspectedCommand {
    let control = jest_worker_control(args);
    let passthrough = query_flag(args)
        || before_separator(args).iter().any(|arg| {
            matches!(
                arg.as_str(),
                "--listTests"
                    | "--showConfig"
                    | "--watch"
                    | "--watchAll"
                    | "--watch=true"
                    | "--watchAll=true"
            )
        });
    InspectedCommand {
        runner: RunnerKind::Jest,
        subcommand: "run".to_string(),
        explicit_workers: control.explicit_workers(),
        worker_control_present: control.present(),
        passthrough,
        invocation_args_offset: 0,
    }
}

fn inspect_vitest(args: &[String]) -> InspectedCommand {
    let control = vitest_worker_control(args);
    InspectedCommand {
        runner: RunnerKind::Vitest,
        subcommand: vitest_subcommand(args),
        explicit_workers: control.explicit_workers(),
        worker_control_present: control.present(),
        passthrough: query_flag(args),
        invocation_args_offset: 0,
    }
}

fn inspect_go(args: &[String], env: &dyn Fn(&str) -> Option<String>) -> InspectedCommand {
    let (subcommand, _) = go_subcommand(args);
    let (runner_args, binary_args) = if subcommand == "test" {
        go_test_arg_regions(args)
    } else {
        (before_separator(args), &[][..])
    };
    let package_jobs = scan_worker_flag(runner_args, &["-p", "--p"]);
    let test_parallel = scan_worker_flag(
        runner_args,
        &[
            "-parallel",
            "--parallel",
            "-test.parallel",
            "--test.parallel",
        ],
    );
    let forwarded_parallel = scan_worker_flag(binary_args, &["-test.parallel", "--test.parallel"]);
    let goflags_jobs = goflags_worker_control(env("GOFLAGS"));
    let worker_control_present = package_jobs.present
        || test_parallel.present
        || forwarded_parallel.present
        || goflags_jobs.present;
    let explicit_workers = forwarded_parallel
        .value
        .or(test_parallel.value)
        .or(package_jobs.value)
        .or(goflags_jobs.value);
    let passthrough = query_flag(runner_args)
        || matches!(
            subcommand.as_str(),
            "version" | "env" | "list" | "fmt" | "vet" | "mod" | "doc" | "help"
        );
    InspectedCommand {
        runner: RunnerKind::Go,
        subcommand,
        explicit_workers,
        worker_control_present,
        passthrough,
        invocation_args_offset: 0,
    }
}

fn cargo_subcommand_index(args: &[String]) -> Option<usize> {
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--" {
            return None;
        }
        if arg.starts_with('+') {
            index += 1;
            continue;
        }
        if arg.starts_with('-') {
            index += if cargo_global_flag_takes_value(arg) {
                2
            } else {
                1
            };
            continue;
        }
        return Some(index);
    }
    None
}

fn cargo_global_flag_takes_value(arg: &str) -> bool {
    matches!(
        arg,
        "--config" | "-Z" | "--color" | "--manifest-path" | "-C" | "--explain"
    )
}

fn cargo_worker_controls(
    args: &[String],
    subcommand: &str,
    env: &dyn Fn(&str) -> Option<String>,
) -> (Option<u32>, bool) {
    let jobs = scan_worker_flag(before_separator(args), &["-j", "--jobs"]);
    let test_threads = if subcommand == "test" {
        // Rust test harness threading is configured after the `cargo test --` separator.
        scan_worker_flag(args, &["--test-threads"])
    } else {
        FlagScan::default()
    };
    let env_jobs = positive_env(env, "CARGO_BUILD_JOBS");
    let env_threads = if subcommand == "test" {
        positive_env(env, "RUST_TEST_THREADS")
    } else {
        None
    };
    let explicit_workers = test_threads
        .value
        .or(env_threads)
        .or(jobs.value)
        .or(env_jobs);
    let worker_control_present =
        jobs.present || test_threads.present || env_jobs.is_some() || env_threads.is_some();
    (explicit_workers, worker_control_present)
}

fn nextest_worker_controls(
    args: &[String],
    env: &dyn Fn(&str) -> Option<String>,
) -> (Option<u32>, bool) {
    let before = before_separator(args);
    let test_threads = scan_worker_flag(before, &["-j", "--test-threads"]);
    let build_jobs = scan_worker_flag(before, &["--build-jobs"]);
    let env_threads = positive_env(env, "NEXTEST_TEST_THREADS");
    let env_build_jobs = positive_env(env, "CARGO_BUILD_JOBS");
    let explicit_workers = test_threads
        .value
        .or(env_threads)
        .or(build_jobs.value)
        .or(env_build_jobs);
    let worker_control_present = test_threads.present
        || build_jobs.present
        || env_threads.is_some()
        || env_build_jobs.is_some();
    (explicit_workers, worker_control_present)
}

fn shape_cargo_args(
    original: &[String],
    subcommand: &str,
    workers: u32,
    env_overrides: &mut BTreeMap<String, String>,
) -> Vec<String> {
    let supports_jobs = matches!(
        subcommand,
        "build" | "test" | "check" | "clippy" | "bench" | "run" | "rustc" | "doc"
    );
    if !supports_jobs {
        return original.to_vec();
    }

    env_overrides.insert("CARGO_BUILD_JOBS".to_string(), workers.to_string());
    if subcommand == "test" {
        env_overrides.insert("RUST_TEST_THREADS".to_string(), workers.to_string());
    }

    append_before_separator(original, &["-j".to_string(), workers.to_string()])
}

fn shape_nextest_args(
    original: &[String],
    subcommand: &str,
    workers: u32,
    env_overrides: &mut BTreeMap<String, String>,
) -> Vec<String> {
    match subcommand {
        "run" => {
            env_overrides.insert("CARGO_BUILD_JOBS".to_string(), workers.to_string());
            env_overrides.insert("NEXTEST_TEST_THREADS".to_string(), workers.to_string());
        }
        "archive" => {
            env_overrides.insert("CARGO_BUILD_JOBS".to_string(), workers.to_string());
        }
        _ => {}
    }
    original.to_vec()
}

fn shape_pytest_args(
    original: &[String],
    workers: u32,
    xdist_available: bool,
    env_overrides: &mut BTreeMap<String, String>,
    warnings: &mut Vec<String>,
) -> Vec<String> {
    let control = pytest_worker_control(original);
    let (args, effective_workers) = match control {
        WorkerControl::None => {
            if !xdist_available || workers <= 1 {
                return original.to_vec();
            }
            env_overrides.insert(
                "PYTEST_XDIST_AUTO_NUM_WORKERS".to_string(),
                workers.to_string(),
            );
            (
                append_before_separator(original, &["-n".to_string(), "auto".to_string()]),
                workers,
            )
        }
        WorkerControl::Adaptive => {
            env_overrides.insert(
                "PYTEST_XDIST_AUTO_NUM_WORKERS".to_string(),
                workers.to_string(),
            );
            (original.to_vec(), workers)
        }
        WorkerControl::Numeric(count) => (original.to_vec(), count),
        WorkerControl::Serial => (original.to_vec(), 1),
        WorkerControl::Unparsed => return original.to_vec(),
    };

    if xdist_available
        && effective_workers > 1
        && has_testmon(original)
        && !has_dist_isolation(original)
    {
        warnings.push(PYTEST_TESTMON_XDIST_WARNING.to_string());
    }
    args
}

fn shape_jest_args(original: &[String], workers: u32) -> Vec<String> {
    // Jest accepts options before file patterns, so put the control in the runner's option
    // region and leave any `--`-separated program arguments untouched.
    let mut shaped = Vec::with_capacity(original.len() + 1);
    shaped.push(format!("--maxWorkers={workers}"));
    shaped.extend_from_slice(original);
    shaped
}

fn shape_vitest_args(original: &[String], workers: u32) -> Vec<String> {
    // Vitest 3 and 4 both accept the top-level `--maxWorkers` control; the legacy nested
    // `--poolOptions.threads.maxThreads` spelling is never emitted.
    append_before_separator(original, &[format!("--maxWorkers={workers}")])
}

fn shape_go_args(original: &[String], subcommand: &str, workers: u32) -> Vec<String> {
    if !matches!(subcommand, "build" | "test" | "install") {
        return original.to_vec();
    }
    let Some(index) = go_subcommand(original).1 else {
        return original.to_vec();
    };

    let mut shaped = Vec::with_capacity(original.len() + 4);
    shaped.extend_from_slice(&original[..=index]);
    shaped.push("-p".to_string());
    shaped.push(workers.to_string());
    shaped.extend_from_slice(&original[index + 1..]);

    if subcommand == "test" {
        let end = go_test_arg_regions(&shaped).0.len();
        shaped.splice(end..end, ["-parallel".to_string(), workers.to_string()]);
    }
    shaped
}

fn go_test_arg_regions(args: &[String]) -> (&[String], &[String]) {
    let args = before_separator(args);
    if let Some(boundary) = args
        .iter()
        .position(|arg| matches!(arg.as_str(), "-args" | "--args"))
    {
        (&args[..boundary], &args[boundary + 1..])
    } else {
        (args, &[])
    }
}

fn append_before_separator(args: &[String], additions: &[String]) -> Vec<String> {
    let end = args
        .iter()
        .position(|arg| arg == "--")
        .unwrap_or(args.len());
    let mut shaped = Vec::with_capacity(args.len() + additions.len());
    shaped.extend_from_slice(&args[..end]);
    shaped.extend_from_slice(additions);
    shaped.extend_from_slice(&args[end..]);
    shaped
}

fn before_separator(args: &[String]) -> &[String] {
    let end = args
        .iter()
        .position(|arg| arg == "--")
        .unwrap_or(args.len());
    &args[..end]
}

fn query_flag(args: &[String]) -> bool {
    before_separator(args)
        .iter()
        .any(|arg| matches!(arg.as_str(), "-h" | "--help" | "-V" | "--version"))
}

fn pytest_query_flag(args: &[String]) -> bool {
    before_separator(args).iter().any(|arg| {
        matches!(
            arg.as_str(),
            "--collect-only" | "--co" | "--fixtures" | "--fixtures-per-test" | "--markers"
        )
    })
}

fn first_positional(args: &[String], fallback: &str) -> String {
    before_separator(args)
        .iter()
        .find(|arg| !arg.starts_with('-') && !arg.starts_with('+'))
        .cloned()
        .unwrap_or_else(|| fallback.to_string())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FlagScan {
    value: Option<u32>,
    present: bool,
}

impl FlagScan {
    fn record(&mut self, raw: &str) {
        self.present = true;
        if self.value.is_none() {
            self.value = parse_worker_count(raw);
        }
    }
}

fn scan_worker_flag(args: &[String], names: &[&str]) -> FlagScan {
    let mut scan = FlagScan::default();
    for (index, arg) in args.iter().enumerate() {
        for name in names {
            if arg == *name {
                scan.present = true;
                if let Some(next) = args.get(index + 1) {
                    scan.record(next);
                }
                break;
            }
            let Some(rest) = arg.strip_prefix(name) else {
                continue;
            };
            if let Some(value) = rest.strip_prefix('=') {
                scan.record(value);
                break;
            }
            if name.len() == 2
                && name.starts_with('-')
                && !rest.is_empty()
                && rest.bytes().all(|byte| byte.is_ascii_digit())
            {
                scan.record(rest);
                break;
            }
        }
    }
    scan
}

fn parse_worker_count(raw: &str) -> Option<u32> {
    raw.trim().parse::<u32>().ok().filter(|count| *count > 0)
}

fn positive_env(env: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<u32> {
    env(name).and_then(|raw| parse_worker_count(&raw))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerControl {
    None,
    Numeric(u32),
    Adaptive,
    Serial,
    Unparsed,
}

impl WorkerControl {
    const fn explicit_workers(self) -> Option<u32> {
        match self {
            Self::Numeric(count) => Some(count),
            Self::Serial => Some(1),
            Self::None | Self::Adaptive | Self::Unparsed => None,
        }
    }

    const fn present(self) -> bool {
        !matches!(self, Self::None)
    }

    fn from_scan(scan: FlagScan) -> Self {
        if !scan.present {
            Self::None
        } else if let Some(count) = scan.value {
            Self::Numeric(count)
        } else {
            Self::Adaptive
        }
    }
}

fn pytest_worker_control(args: &[String]) -> WorkerControl {
    let args = before_separator(args);
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "-p" {
            if args.get(index + 1).is_some_and(|value| value == "no:xdist") {
                return WorkerControl::Serial;
            }
            index += 1;
        } else if arg == "-pno:xdist" || arg == "-p=no:xdist" {
            return WorkerControl::Serial;
        } else if arg == "-n" || arg == "--numprocesses" {
            return args
                .get(index + 1)
                .map_or(WorkerControl::Unparsed, |value| parse_pytest_count(value));
        } else if let Some(value) = arg.strip_prefix("--numprocesses=") {
            return parse_pytest_count(value);
        } else if let Some(value) = arg.strip_prefix("-n")
            && !value.is_empty()
        {
            return parse_pytest_count(value);
        }
        index += 1;
    }
    WorkerControl::None
}

fn parse_pytest_count(raw: &str) -> WorkerControl {
    match raw {
        "auto" | "logical" => WorkerControl::Adaptive,
        _ => match raw.parse::<u32>() {
            Ok(0) => WorkerControl::Serial,
            Ok(count) => WorkerControl::Numeric(count),
            Err(_) => WorkerControl::Unparsed,
        },
    }
}

fn jest_worker_control(args: &[String]) -> WorkerControl {
    let args = before_separator(args);
    if args
        .iter()
        .any(|arg| matches!(arg.as_str(), "-i" | "--runInBand"))
    {
        return WorkerControl::Serial;
    }
    WorkerControl::from_scan(scan_worker_flag(args, &["-w", "--maxWorkers"]))
}

fn vitest_worker_control(args: &[String]) -> WorkerControl {
    let args = before_separator(args);
    if args.iter().any(|arg| {
        matches!(
            arg.as_str(),
            "--no-file-parallelism" | "--single-thread" | "--file-parallelism=false"
        )
    }) {
        return WorkerControl::Serial;
    }
    WorkerControl::from_scan(scan_worker_flag(
        args,
        &[
            "--maxWorkers",
            "--max-workers",
            "--minWorkers",
            "--min-workers",
            "--poolOptions.threads.maxThreads",
            "--poolOptions.threads.minThreads",
        ],
    ))
}

fn vitest_subcommand(args: &[String]) -> String {
    if before_separator(args)
        .iter()
        .any(|arg| arg == "run" || arg == "--run")
    {
        "run".to_string()
    } else {
        "watch".to_string()
    }
}

fn go_subcommand(args: &[String]) -> (String, Option<usize>) {
    let args = before_separator(args);
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "-C" {
            index += 2;
            continue;
        }
        if arg.starts_with('-') {
            index += 1;
            continue;
        }
        return (arg.clone(), Some(index));
    }
    ("help".to_string(), None)
}

fn goflags_worker_control(raw: Option<String>) -> FlagScan {
    let Some(raw) = raw else {
        return FlagScan::default();
    };
    let tokens = raw
        .split_whitespace()
        .map(str::to_string)
        .collect::<Vec<_>>();
    scan_worker_flag(&tokens, &["-p", "--p"])
}

fn has_testmon(args: &[String]) -> bool {
    before_separator(args)
        .iter()
        .any(|arg| arg == "--testmon" || arg.starts_with("--testmon-"))
}

fn has_dist_isolation(args: &[String]) -> bool {
    let args = before_separator(args);
    args.iter()
        .any(|arg| matches!(arg.as_str(), "--dist=loadfile" | "--dist=loadscope"))
        || args
            .windows(2)
            .any(|pair| pair[0] == "--dist" && matches!(pair[1].as_str(), "loadfile" | "loadscope"))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{
        AdapterCapabilities, FORBIDDEN_ENV_VARS, RunnerKind, WorkerControl,
        inspect_command_with_env, jest_worker_control, pytest_worker_control, shape_command,
        vitest_worker_control,
    };

    fn to_vec(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn inspect(program: &str, args: &[&str]) -> super::InspectedCommand {
        inspect_command_with_env(Path::new(program), &to_vec(args), &|_| None)
    }

    #[test]
    fn cargo_respects_explicit_flags() {
        let cargo_args = to_vec(&["test", "--workspace", "--", "--nocapture"]);
        let cargo_inspected = inspect("cargo", &["test", "--workspace", "--", "--nocapture"]);
        assert_eq!(cargo_inspected.runner, RunnerKind::Cargo);
        assert_eq!(cargo_inspected.explicit_workers, None);
        let shaped_cargo = shape_command(
            &cargo_inspected,
            &cargo_args,
            3,
            "tc_1",
            AdapterCapabilities::default(),
        );
        assert_eq!(
            shaped_cargo.args,
            to_vec(&["test", "--workspace", "-j", "3", "--", "--nocapture"])
        );

        let explicit_cargo_args = to_vec(&["test", "-j8", "--workspace"]);
        let explicit_cargo = inspect("cargo", &["test", "-j8", "--workspace"]);
        assert_eq!(explicit_cargo.explicit_workers, Some(8));
        let shaped_explicit_cargo = shape_command(
            &explicit_cargo,
            &explicit_cargo_args,
            2,
            "tc_2",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_explicit_cargo.args, explicit_cargo_args);
    }

    #[test]
    fn nextest_uses_environment_controls() {
        let nx_args = to_vec(&["nextest", "run", "--workspace"]);
        let nx_inspected = inspect("cargo", &["nextest", "run", "--workspace"]);
        assert_eq!(nx_inspected.runner, RunnerKind::Nextest);
        assert_eq!(nx_inspected.explicit_workers, None);
        let shaped_nx = shape_command(
            &nx_inspected,
            &nx_args,
            4,
            "tc_3",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_nx.args, nx_args);
        assert_eq!(
            shaped_nx.env_overrides.get("NEXTEST_TEST_THREADS"),
            Some(&"4".to_string())
        );
        assert_eq!(
            shaped_nx.env_overrides.get("CARGO_BUILD_JOBS"),
            Some(&"4".to_string())
        );
    }

    #[test]
    fn pytest_uses_auto_selector_and_preserves_explicit_counts() {
        let py_args = to_vec(&["tests/unit"]);
        let py_inspected = inspect("pytest", &["tests/unit"]);
        assert_eq!(py_inspected.runner, RunnerKind::Pytest);
        assert_eq!(py_inspected.explicit_workers, None);
        let shaped_py = shape_command(
            &py_inspected,
            &py_args,
            3,
            "tc_4",
            AdapterCapabilities {
                pytest_xdist_available: true,
            },
        );
        assert_eq!(shaped_py.args, to_vec(&["tests/unit", "-n", "auto"]));
        assert_eq!(
            shaped_py.env_overrides.get("PYTEST_XDIST_AUTO_NUM_WORKERS"),
            Some(&"3".to_string())
        );

        let py_explicit_args = to_vec(&["-n", "2", "tests/unit"]);
        let py_explicit = inspect("pytest", &["-n", "2", "tests/unit"]);
        assert_eq!(py_explicit.explicit_workers, Some(2));
        let shaped_py_exp = shape_command(
            &py_explicit,
            &py_explicit_args,
            6,
            "tc_5",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_py_exp.args, py_explicit_args);
        assert!(
            !shaped_py_exp
                .env_overrides
                .contains_key("PYTEST_XDIST_AUTO_NUM_WORKERS")
        );
    }

    #[test]
    fn vitest_respects_explicit_max_workers() {
        let vit_args = to_vec(&["run"]);
        let vit_inspected = inspect("vitest", &["run"]);
        assert_eq!(vit_inspected.runner, RunnerKind::Vitest);
        let shaped_vit = shape_command(
            &vit_inspected,
            &vit_args,
            2,
            "tc_6",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_vit.args, to_vec(&["run", "--maxWorkers=2"]));

        let vit_explicit_args = to_vec(&["run", "--maxWorkers=1"]);
        let vit_explicit = inspect("vitest", &["run", "--maxWorkers=1"]);
        assert_eq!(vit_explicit.explicit_workers, Some(1));
        let shaped_vit_exp = shape_command(
            &vit_explicit,
            &vit_explicit_args,
            4,
            "tc_7",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_vit_exp.args, vit_explicit_args);
    }

    #[test]
    fn forbidden_env_vars_never_set() {
        for (bin, args) in [
            ("cargo", to_vec(&["test"])),
            ("cargo", to_vec(&["nextest", "run"])),
            ("cargo-nextest", to_vec(&["run"])),
            ("pytest", to_vec(&["tests/"])),
            ("jest", to_vec(&["--coverage"])),
            ("vitest", to_vec(&["run"])),
            ("go", to_vec(&["test", "./..."])),
            ("echo", to_vec(&["hello"])),
        ] {
            let inspected = inspect_command_with_env(Path::new(bin), &args, &|_| None);
            let shaped = shape_command(
                &inspected,
                &args,
                4,
                "tc_env",
                AdapterCapabilities::default(),
            );
            for forbidden in FORBIDDEN_ENV_VARS {
                assert!(
                    !shaped.env_overrides.contains_key(*forbidden),
                    "forbidden env var {forbidden} must never be set for {bin}"
                );
            }
        }
    }

    #[test]
    fn pytest_worker_control_distinguishes_auto_serial_and_numeric() {
        assert_eq!(
            pytest_worker_control(&to_vec(&["-n", "auto"])),
            WorkerControl::Adaptive
        );
        assert_eq!(
            pytest_worker_control(&to_vec(&["-n", "0"])),
            WorkerControl::Serial
        );
        assert_eq!(
            pytest_worker_control(&to_vec(&["--numprocesses=4"])),
            WorkerControl::Numeric(4)
        );
        assert_eq!(
            pytest_worker_control(&to_vec(&["-p", "no:xdist"])),
            WorkerControl::Serial
        );
        assert_eq!(
            pytest_worker_control(&to_vec(&["tests/"])),
            WorkerControl::None
        );
    }

    #[test]
    fn worker_scanners_stop_at_option_separator() {
        assert_eq!(
            jest_worker_control(&to_vec(&["--", "-w", "2"])),
            WorkerControl::None
        );
        assert_eq!(
            vitest_worker_control(&to_vec(&["--", "--maxWorkers=2"])),
            WorkerControl::None
        );
        assert_eq!(
            pytest_worker_control(&to_vec(&["--", "-n", "2"])),
            WorkerControl::None
        );
    }
}
