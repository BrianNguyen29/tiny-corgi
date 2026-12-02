//! Runner detection, explicit worker flag extraction (`INV-05`), and argument/env shaping (`INV-06`).

use std::collections::BTreeMap;
use std::path::Path;

/// Environment variables owned by the program-under-test that `tinycorgi` MUST NEVER set (`INV-06`).
pub const FORBIDDEN_ENV_VARS: &[&str] = &["RAYON_NUM_THREADS", "GOMAXPROCS", "NODE_OPTIONS"];

/// Recognized test/build runner identity inferred from the command invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunnerKind {
    /// Rust `cargo` (`test`, `build`, `check`, `clippy`, etc.).
    Cargo,
    /// `cargo nextest` or `cargo-nextest`.
    Nextest,
    /// Python `pytest` (`pytest`, `python -m pytest`).
    Pytest,
    /// JavaScript/TypeScript `vitest`.
    Vitest,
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
            Self::Vitest => "vitest",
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
}

/// Classifies `program` + `args` and extracts any explicit caller worker count (`INV-05`).
#[must_use]
pub fn inspect_command(program: &Path, args: &[String]) -> InspectedCommand {
    let raw_bin = program.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let bin_name = raw_bin.strip_suffix(".exe").unwrap_or(raw_bin);
    let lower_bin = bin_name.to_ascii_lowercase();

    if lower_bin == "cargo" {
        return inspect_cargo(args);
    }
    if lower_bin == "cargo-nextest" || lower_bin == "nextest" {
        return InspectedCommand {
            runner: RunnerKind::Nextest,
            subcommand: extract_first_positional(args, "run"),
            explicit_workers: extract_explicit_workers(args, RunnerKind::Nextest),
            invocation_args_offset: 0,
        };
    }
    if lower_bin == "pytest" || lower_bin == "py.test" {
        return InspectedCommand {
            runner: RunnerKind::Pytest,
            subcommand: "run".to_string(),
            explicit_workers: extract_explicit_workers(args, RunnerKind::Pytest),
            invocation_args_offset: 0,
        };
    }
    if is_python_binary(&lower_bin) && args.len() >= 2 && args[0] == "-m" && args[1] == "pytest" {
        return InspectedCommand {
            runner: RunnerKind::Pytest,
            subcommand: "run".to_string(),
            explicit_workers: extract_explicit_workers(&args[2..], RunnerKind::Pytest),
            invocation_args_offset: 2,
        };
    }
    if lower_bin == "vitest" {
        let sub = extract_first_positional(args, "run");
        return InspectedCommand {
            runner: RunnerKind::Vitest,
            subcommand: sub,
            explicit_workers: extract_explicit_workers(args, RunnerKind::Vitest),
            invocation_args_offset: 0,
        };
    }

    InspectedCommand {
        runner: RunnerKind::Generic,
        subcommand: extract_first_positional(args, "exec"),
        explicit_workers: None,
        invocation_args_offset: 0,
    }
}

/// Shapes `args` and safe runner environment overrides for `workers`, strictly honoring
/// [`InspectedCommand::explicit_workers`] (`INV-05`) and never touching [`FORBIDDEN_ENV_VARS`] (`INV-06`).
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

    if inspected.explicit_workers.is_some() {
        return ShapedCommand {
            args: original_args.to_vec(),
            env_overrides,
        };
    }

    let args = match inspected.runner {
        RunnerKind::Cargo => shape_cargo_args(
            original_args,
            &inspected.subcommand,
            effective_workers,
            &mut env_overrides,
        ),
        RunnerKind::Nextest => {
            env_overrides.insert(
                "CARGO_BUILD_JOBS".to_string(),
                effective_workers.to_string(),
            );
            shape_nextest_args(original_args, effective_workers)
        }
        RunnerKind::Pytest => shape_pytest_args(
            original_args,
            effective_workers,
            caps.pytest_xdist_available,
        ),
        RunnerKind::Vitest => shape_vitest_args(original_args, effective_workers),
        RunnerKind::Generic => original_args.to_vec(),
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
    }
}

/// Probes whether `pytest-xdist` is importable in the environment associated with `program`.
#[must_use]
pub fn probe_pytest_xdist_available(program: &Path) -> bool {
    let bin_name = program
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();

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

fn inspect_cargo(args: &[String]) -> InspectedCommand {
    let mut subcommand = "default".to_string();
    for arg in args {
        if arg == "--" {
            break;
        }
        if !arg.starts_with('-') {
            subcommand.clone_from(arg);
            break;
        }
    }

    if subcommand == "nextest" {
        return InspectedCommand {
            runner: RunnerKind::Nextest,
            subcommand: "run".to_string(),
            explicit_workers: extract_explicit_workers(args, RunnerKind::Nextest),
            invocation_args_offset: 0,
        };
    }

    InspectedCommand {
        runner: RunnerKind::Cargo,
        subcommand,
        explicit_workers: extract_explicit_workers(args, RunnerKind::Cargo),
        invocation_args_offset: 0,
    }
}

fn extract_first_positional(args: &[String], fallback: &str) -> String {
    args.iter()
        .take_while(|a| a.as_str() != "--")
        .find(|a| !a.starts_with('-'))
        .cloned()
        .unwrap_or_else(|| fallback.to_string())
}

fn is_python_binary(lower_bin: &str) -> bool {
    lower_bin == "python" || lower_bin == "python3" || lower_bin.starts_with("python3.")
}

fn extract_explicit_workers(args: &[String], runner: RunnerKind) -> Option<u32> {
    for (idx, arg) in args.iter().enumerate() {
        match runner {
            RunnerKind::Cargo | RunnerKind::Nextest => {
                if let Some(val) = parse_flag_value(
                    arg,
                    args.get(idx + 1).map(String::as_str),
                    &["-j", "--jobs", "--test-threads"],
                ) {
                    return Some(val);
                }
            }
            RunnerKind::Pytest => {
                if let Some(val) =
                    parse_pytest_worker_flag(arg, args.get(idx + 1).map(String::as_str))
                {
                    return Some(val);
                }
            }
            RunnerKind::Vitest => {
                if let Some(val) = parse_flag_value(
                    arg,
                    args.get(idx + 1).map(String::as_str),
                    &["--maxWorkers"],
                ) {
                    return Some(val);
                }
            }
            RunnerKind::Generic => {}
        }
    }
    None
}

fn parse_flag_value(arg: &str, next: Option<&str>, names: &[&str]) -> Option<u32> {
    for name in names {
        if arg == *name {
            return next.and_then(|v| v.parse::<u32>().ok()).filter(|n| *n > 0);
        }
        if let Some(rest) = arg.strip_prefix(&format!("{name}=")) {
            return rest.parse::<u32>().ok().filter(|n| *n > 0);
        }
        if *name == "-j" && arg.starts_with("-j") && arg.len() > 2 {
            return arg[2..].parse::<u32>().ok().filter(|n| *n > 0);
        }
    }
    None
}

fn parse_pytest_worker_flag(arg: &str, next: Option<&str>) -> Option<u32> {
    if arg == "-n" || arg == "--numprocesses" {
        return next.map(parse_xdist_count);
    }
    if let Some(rest) = arg.strip_prefix("--numprocesses=") {
        return Some(parse_xdist_count(rest));
    }
    if let Some(rest) = arg.strip_prefix("-n")
        && !rest.is_empty()
    {
        return Some(parse_xdist_count(rest));
    }
    None
}

fn parse_xdist_count(raw: &str) -> u32 {
    if raw == "auto" || raw == "logical" {
        return std::thread::available_parallelism()
            .map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));
    }
    raw.parse::<u32>().unwrap_or(1)
}

fn shape_cargo_args(
    original: &[String],
    subcommand: &str,
    workers: u32,
    env_overrides: &mut BTreeMap<String, String>,
) -> Vec<String> {
    let supports_jobs = matches!(
        subcommand,
        "build" | "test" | "check" | "clippy" | "bench" | "run" | "rustc"
    );
    if !supports_jobs {
        return original.to_vec();
    }

    env_overrides.insert("CARGO_BUILD_JOBS".to_string(), workers.to_string());
    if subcommand == "test" {
        env_overrides.insert("RUST_TEST_THREADS".to_string(), workers.to_string());
    }

    let mut out = Vec::with_capacity(original.len() + 2);
    if let Some(sep_idx) = original.iter().position(|a| a == "--") {
        out.extend_from_slice(&original[..sep_idx]);
        out.push("-j".to_string());
        out.push(workers.to_string());
        out.extend_from_slice(&original[sep_idx..]);
    } else {
        out.extend_from_slice(original);
        out.push("-j".to_string());
        out.push(workers.to_string());
    }
    out
}

fn shape_nextest_args(original: &[String], workers: u32) -> Vec<String> {
    let mut out = Vec::with_capacity(original.len() + 2);
    if let Some(sep_idx) = original.iter().position(|a| a == "--") {
        out.extend_from_slice(&original[..sep_idx]);
        out.push("--test-threads".to_string());
        out.push(workers.to_string());
        out.extend_from_slice(&original[sep_idx..]);
    } else {
        out.extend_from_slice(original);
        out.push("--test-threads".to_string());
        out.push(workers.to_string());
    }
    out
}

fn shape_pytest_args(original: &[String], workers: u32, xdist_available: bool) -> Vec<String> {
    if !xdist_available || workers <= 1 {
        return original.to_vec();
    }
    let mut out = Vec::with_capacity(original.len() + 2);
    out.extend_from_slice(original);
    out.push("-n".to_string());
    out.push(workers.to_string());
    out
}

fn shape_vitest_args(original: &[String], workers: u32) -> Vec<String> {
    let mut out = Vec::with_capacity(original.len() + 2);
    out.extend_from_slice(original);
    out.push("--maxWorkers".to_string());
    out.push(workers.to_string());
    out
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{
        AdapterCapabilities, FORBIDDEN_ENV_VARS, RunnerKind, inspect_command, shape_command,
    };

    fn to_vec(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn adapters_core_3_respect_explicit_flags() {
        // 1. Cargo without explicit -j -> injects -j W before `--`
        let cargo_args = to_vec(&["test", "--workspace", "--", "--nocapture"]);
        let cargo_inspected = inspect_command(Path::new("cargo"), &cargo_args);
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

        // Cargo WITH explicit `-j8` -> preserves caller flags untouched (INV-05)
        let explicit_cargo_args = to_vec(&["test", "-j8", "--workspace"]);
        let explicit_cargo = inspect_command(Path::new("cargo"), &explicit_cargo_args);
        assert_eq!(explicit_cargo.explicit_workers, Some(8));
        let shaped_explicit_cargo = shape_command(
            &explicit_cargo,
            &explicit_cargo_args,
            2,
            "tc_2",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_explicit_cargo.args, explicit_cargo_args);

        // Nextest without & with explicit `--test-threads`
        let nx_args = to_vec(&["nextest", "run", "--workspace"]);
        let nx_inspected = inspect_command(Path::new("cargo"), &nx_args);
        assert_eq!(nx_inspected.runner, RunnerKind::Nextest);
        assert_eq!(nx_inspected.explicit_workers, None);
        let shaped_nx = shape_command(
            &nx_inspected,
            &nx_args,
            4,
            "tc_3",
            AdapterCapabilities::default(),
        );
        assert_eq!(
            shaped_nx.args,
            to_vec(&["nextest", "run", "--workspace", "--test-threads", "4"])
        );

        // 2. Pytest without & with explicit `-n 2` / `--numprocesses=4`
        let py_args = to_vec(&["tests/unit"]);
        let py_inspected = inspect_command(Path::new("pytest"), &py_args);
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
        assert_eq!(shaped_py.args, to_vec(&["tests/unit", "-n", "3"]));

        let py_explicit_args = to_vec(&["-n", "2", "tests/unit"]);
        let py_explicit = inspect_command(Path::new("pytest"), &py_explicit_args);
        assert_eq!(py_explicit.explicit_workers, Some(2));
        let shaped_py_exp = shape_command(
            &py_explicit,
            &py_explicit_args,
            6,
            "tc_5",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_py_exp.args, py_explicit_args);

        // 3. Vitest without & with explicit `--maxWorkers=1`
        let vit_args = to_vec(&["run"]);
        let vit_inspected = inspect_command(Path::new("vitest"), &vit_args);
        assert_eq!(vit_inspected.runner, RunnerKind::Vitest);
        let shaped_vit = shape_command(
            &vit_inspected,
            &vit_args,
            2,
            "tc_6",
            AdapterCapabilities::default(),
        );
        assert_eq!(shaped_vit.args, to_vec(&["run", "--maxWorkers", "2"]));

        let vit_explicit_args = to_vec(&["run", "--maxWorkers=1"]);
        let vit_explicit = inspect_command(Path::new("vitest"), &vit_explicit_args);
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
            ("pytest", to_vec(&["tests/"])),
            ("vitest", to_vec(&["run"])),
            ("echo", to_vec(&["hello"])),
        ] {
            let inspected = inspect_command(Path::new(bin), &args);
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
}
