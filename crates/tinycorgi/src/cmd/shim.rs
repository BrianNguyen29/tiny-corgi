//! Opt-in PATH links for supported direct runner adapters.
//!
//! Unix links are symlinks to this executable. Windows links are hard links to
//! `tinycorgi.exe` carrying a `.exe` suffix (`cargo.exe`, `pytest.exe`, …), and a
//! link that resolves to a real `.cmd`/`.bat` runner is launched through
//! `cmd.exe /d /s /c` only when every operand can be quoted verbatim. Managed batch
//! launches classify the original runner argv and spawn the shell inside the client-side
//! Win32 Job Object.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use clap::{Args, Subcommand};
use tinycorgi_core::adapters::{RunnerKind, inspect_command};
use tinycorgi_protocol::{IngressOrigin, LeaseId};

use crate::cmd::doctor::{default_shim_dir, is_executable_file};
use crate::executor::{ExecutionRequest, LaunchMode};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
use unix as imp;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows as imp;

#[cfg(any(windows, test))]
mod cmd_policy;

pub(crate) const DEPTH_ENV: &str = "TINYCORGI_SHIM_DEPTH";

/// Exit status reported when a runner never ran.
pub(crate) const EXIT_NOT_RUN: i32 = 127;

/// Windows `.cmd`/`.bat` launch through the system `cmd.exe`.
#[cfg(windows)]
#[derive(Debug)]
pub(crate) struct BatchLaunch {
    /// Absolute path to the system `cmd.exe`.
    shell: PathBuf,
    /// Single `/s /c` operand already quoted by the batch quoting policy.
    command_line: String,
}

#[cfg(windows)]
impl BatchLaunch {
    /// Splits this launch into the shell program, fixed switches, and verbatim operand.
    pub(crate) fn into_prepared_parts(self) -> (PathBuf, Vec<String>, String) {
        let switches: Vec<String> = ["/d", "/v:off", "/s", "/c"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        (self.shell, switches, self.command_line)
    }
}

/// Builds the validated shell launch for a Windows batch runner.
#[cfg(windows)]
pub(crate) fn batch_launch(program: &Path, args: &[OsString]) -> Result<BatchLaunch, String> {
    imp::batch_launch(program, args)
}

/// Nested shim hops allowed before the chain is treated as a resolution loop.
const MAX_DEPTH: u8 = 4;

const DIRECT_RUNNERS: &[&str] = &["cargo", "cargo-nextest", "go", "jest", "pytest", "vitest"];
const ENTRYPOINTS: &[&str] = &["npm", "pnpm", "yarn", "bun", "uv", "make"];

#[derive(Debug, Args)]
pub struct ShimArgs {
    #[command(subcommand)]
    command: ShimCommand,
}

#[derive(Debug, Subcommand)]
enum ShimCommand {
    /// Install direct runner links. Add the reported directory to PATH to enable them.
    Install {
        /// Link directory (defaults to ~/.tinycorgi/shims).
        #[arg(long)]
        dir: Option<PathBuf>,
    },
    /// Remove links that point to the current tinycorgi binary.
    Uninstall {
        /// Link directory (defaults to ~/.tinycorgi/shims).
        #[arg(long)]
        dir: Option<PathBuf>,
    },
    /// Report the state of each supported direct runner link.
    Status {
        /// Link directory (defaults to ~/.tinycorgi/shims).
        #[arg(long)]
        dir: Option<PathBuf>,
    },
}

pub fn execute(args: &ShimArgs) -> anyhow::Result<i32> {
    let dir = match &args.command {
        ShimCommand::Install { dir }
        | ShimCommand::Uninstall { dir }
        | ShimCommand::Status { dir } => dir.as_deref(),
    };
    let dir = match dir {
        Some(dir) => dir.to_path_buf(),
        None => default_shim_dir().context("no default shim directory; supply --dir")?,
    };
    let executable = std::env::current_exe()?.canonicalize()?;
    match args.command {
        ShimCommand::Install { .. } => {
            let config = crate::config::load_host_config(None)?;
            let enabled = DIRECT_RUNNERS
                .iter()
                .copied()
                .filter(|name| config.shims.direct.iter().any(|value| value == name))
                .chain(
                    ENTRYPOINTS
                        .iter()
                        .copied()
                        .filter(|name| config.shims.entrypoints.iter().any(|value| value == name)),
                )
                .chain(
                    ["python", "python3"]
                        .into_iter()
                        .filter(|_| config.shims.python),
                );
            install_links(&dir, &executable, enabled)?;
        }
        ShimCommand::Uninstall { .. } => uninstall_links(&dir, &executable)?,
        ShimCommand::Status { .. } => {
            for (file_name, path) in link_paths(&dir) {
                let state = match std::fs::symlink_metadata(&path) {
                    Ok(_) if imp::owned_link(&path, &executable) => "installed",
                    Ok(_) => "other",
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => "missing",
                    Err(error) => {
                        return Err(error).with_context(|| format!("inspect {}", path.display()));
                    }
                };
                println!("{}\t{state}", file_name.to_string_lossy());
            }
        }
    }
    Ok(0)
}

/// Link file name and full path for every supported runner, in report order.
fn link_paths(dir: &Path) -> impl Iterator<Item = (OsString, PathBuf)> {
    shim_names().map(|runner| {
        let file_name = imp::link_file_name(runner);
        let path = dir.join(&file_name);
        (file_name, path)
    })
}

pub(super) fn shim_names() -> impl Iterator<Item = &'static str> {
    DIRECT_RUNNERS
        .iter()
        .chain(ENTRYPOINTS)
        .copied()
        .chain(["python", "python3"])
}

fn install_links(
    dir: &Path,
    executable: &Path,
    enabled: impl Iterator<Item = &'static str>,
) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let dir = dir.canonicalize()?;
    let links: Vec<_> = enabled
        .map(|name| dir.join(imp::link_file_name(name)))
        .collect();
    for path in &links {
        if std::fs::symlink_metadata(path).is_ok() {
            ensure!(
                imp::owned_link(path, executable),
                "{} already exists",
                path.display()
            );
        }
    }
    for path in &links {
        match imp::create_link(executable, path) {
            Ok(()) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && imp::owned_link(path, executable) => {}
            Err(error) => return Err(error).with_context(|| format!("install {}", path.display())),
        }
    }
    println!("{}", dir.display());
    Ok(())
}

fn uninstall_links(dir: &Path, executable: &Path) -> anyhow::Result<()> {
    for (_, path) in link_paths(dir) {
        if imp::owned_link(&path, executable)
            && let Err(error) = std::fs::remove_file(&path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            return Err(error).with_context(|| format!("remove {}", path.display()));
        }
    }
    Ok(())
}

/// Finds the first runner on the supplied PATH, including owned shims.
pub(crate) fn first_runner_on_path(name: &str, directories: &[PathBuf]) -> Option<PathBuf> {
    #[cfg(unix)]
    let candidates = [OsString::from(name)];
    #[cfg(windows)]
    let candidates = {
        let suffixes = cmd_policy::pathext_suffixes(std::env::var_os("PATHEXT").as_deref());
        cmd_policy::pathext_candidates(name, &suffixes)
    };
    let runner = directories.iter().find_map(|directory| {
        candidates
            .iter()
            .map(|name| directory.join(name))
            .find(|path| is_executable_file(path))
    });
    #[cfg(windows)]
    let runner = runner.map(imp::with_runner_filename_case);
    runner
}

/// Whether `path` is a shim link owned by the tinycorgi binary running this process.
///
/// Ownership, not the link directory, decides: a shim installed with `--dir` into any PATH entry
/// is recognized as long as it resolves to this executable.
pub(crate) fn owned_shim(path: &Path) -> bool {
    let Ok(executable) = std::env::current_exe().and_then(|exe| exe.canonicalize()) else {
        return false;
    };
    imp::owned_link(path, &executable)
        || path
            .canonicalize()
            .is_ok_and(|resolved| resolved == executable)
}

pub(crate) fn invocation() -> Option<(String, Vec<OsString>)> {
    let mut args = std::env::args_os();
    let argv0 = PathBuf::from(args.next()?);
    let name = imp::shim_name(&argv0)?;
    shim_names()
        .any(|runner| runner == name)
        .then(|| (name, args.collect()))
}

pub(crate) fn dispatch(name: &str, args: &[OsString]) -> anyhow::Result<i32> {
    let depth = match std::env::var(DEPTH_ENV) {
        Ok(value) => value
            .parse::<u8>()
            .context("invalid shim recursion depth")?,
        Err(std::env::VarError::NotPresent) => 0,
        Err(error) => return Err(error).context("invalid shim recursion depth"),
    };
    ensure!(depth < MAX_DEPTH, "shim recursion limit reached for {name}");
    let program = imp::locate_real_runner(name, &std::env::current_exe()?)?;
    let cwd = std::env::current_dir()?;
    // A validated inherited lease bypasses negotiation even when applying its worker bound;
    // stale or unrelated environment values keep normal daemon scheduling.
    if let Some(lease_id) = crate::executor::inherited_lease::inherited_lease() {
        if let Some(shaped) = shape_nested(name, &program, args, &lease_id) {
            let args = shaped
                .args
                .into_iter()
                .map(OsString::from)
                .collect::<Vec<_>>();
            return Ok(imp::run_with_env(
                &program,
                &args,
                &cwd,
                depth + 1,
                &shaped.env_overrides,
            ));
        }
        return Ok(imp::run(&program, args, &cwd, depth + 1));
    }
    let utf8 = args
        .iter()
        .map(|arg| arg.to_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>();
    let Some((raw_args, origin)) =
        utf8.and_then(|args| managed_origin(name, &args).map(|origin| (args, origin)))
    else {
        return Ok(imp::run(&program, args, &cwd, depth + 1));
    };
    #[cfg(windows)]
    let launch = if imp::is_batch_file(&program) {
        // Reject unquotable input before requesting a lease or starting a shell.
        if let Err(reason) = imp::batch_launch(&program, args) {
            eprintln!("[tinycorgi] {reason}");
            return Ok(EXIT_NOT_RUN);
        }
        LaunchMode::WindowsBatch
    } else {
        LaunchMode::Direct
    };
    #[cfg(not(windows))]
    let launch = LaunchMode::Direct;
    crate::init_tracing();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(crate::executor::execute_managed_command(ExecutionRequest {
        program,
        raw_args,
        cwd,
        priority: None,
        locks: Vec::new(),
        no_autostart: false,
        socket: None,
        config: None,
        max_workers: None,
        origin,
        launch,
        shim_depth: Some(depth + 1),
        job_dir: None,
    }))
}

fn shape_nested(
    name: &str,
    program: &Path,
    args: &[OsString],
    lease_id: &LeaseId,
) -> Option<tinycorgi_core::adapters::ShapedCommand> {
    use tinycorgi_core::adapters::{AdapterCapabilities, shape_command};

    let workers = std::env::var(crate::executor::inherited_lease::WORKERS_ENV)
        .ok()?
        .parse::<std::num::NonZeroU32>()
        .ok()?;
    let args = args
        .iter()
        .map(|arg| arg.to_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()?;
    if !managed_direct_invocation(name, &args) {
        return None;
    }
    let inspected = inspect_command(program, &args);
    // Explicit adaptive pytest flags still receive a bound. Implicit xdist injection
    // requires a capability probe, which must stay off the nested passthrough path.
    Some(shape_command(
        &inspected,
        &args,
        workers.get(),
        lease_id.as_str(),
        AdapterCapabilities {
            pytest_xdist_available: false,
        },
    ))
}

/// Identifies invocations admitted by a PATH shim.
pub(crate) fn managed_origin(name: &str, args: &[String]) -> Option<IngressOrigin> {
    if managed_direct_invocation(name, args) {
        return Some(IngressOrigin::DirectShim);
    }
    if args
        .iter()
        .take_while(|arg| arg.as_str() != "--")
        .any(|arg| matches!(arg.as_str(), "-h" | "--help" | "--version"))
    {
        return None;
    }
    let first = args.first()?.as_str();
    let second = args.get(1).map(String::as_str);
    let managed = match (name, first, second) {
        ("npm" | "pnpm" | "yarn" | "bun", "run", Some(script)) => is_build_or_test_target(script),
        ("pnpm", "exec", Some("jest" | "vitest"))
        | ("npm", "t" | "test", _)
        | ("uv", "run", Some("pytest" | "py.test")) => true,
        ("pnpm" | "yarn" | "bun" | "make", target, _) => is_build_or_test_target(target),
        ("uv", "tool", Some("run")) => {
            matches!(args.get(2).map(String::as_str), Some("pytest" | "py.test"))
        }
        _ => false,
    };
    managed.then_some(IngressOrigin::EntrypointShim)
}

fn is_build_or_test_target(name: &str) -> bool {
    matches!(
        name.split([':', '-']).next(),
        Some("test" | "build" | "check" | "ci")
    )
}

fn managed_direct_invocation(name: &str, args: &[String]) -> bool {
    if !matches!(name, "python" | "python3") && !DIRECT_RUNNERS.contains(&name) {
        return false;
    }
    let inspected = inspect_command(Path::new(name), args);
    !inspected.passthrough
        && match inspected.runner {
            RunnerKind::Cargo => matches!(
                inspected.subcommand.as_str(),
                "build" | "check" | "clippy" | "test" | "bench" | "run" | "doc"
            ),
            RunnerKind::Nextest => matches!(inspected.subcommand.as_str(), "run" | "archive"),
            RunnerKind::Go => matches!(inspected.subcommand.as_str(), "build" | "test" | "install"),
            RunnerKind::Pytest | RunnerKind::Jest => true,
            RunnerKind::Vitest => {
                inspected.subcommand == "run"
                    || (args.is_empty()
                        && std::env::var("CI").is_ok_and(|ci| matches!(ci.as_str(), "true" | "1")))
            }
            RunnerKind::Generic => false,
        }
}

pub(crate) fn exec_runner<I, S>(program: &Path, args: I, cwd: &Path, depth: u8) -> i32
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let args = args
        .into_iter()
        .map(|arg| arg.as_ref().to_os_string())
        .collect::<Vec<_>>();
    imp::run(program, &args, cwd, depth)
}
