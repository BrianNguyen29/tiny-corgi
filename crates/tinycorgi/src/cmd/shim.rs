//! Opt-in Unix PATH links for supported direct runner adapters.

use std::ffi::{OsStr, OsString};
use std::os::unix::fs::{MetadataExt, symlink};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use clap::{Args, Subcommand};
use tinycorgi_protocol::{IngressOrigin, LeaseId};

use crate::cmd::doctor::{default_shim_dir, is_executable_file, path_directories};
use crate::executor::ExecutionRequest;

pub(crate) const DEPTH_ENV: &str = "TINYCORGI_SHIM_DEPTH";
const RUNNERS: &[&str] = &["cargo", "cargo-nextest", "pytest", "vitest"];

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
        ShimCommand::Install { .. } => install_links(&dir, &executable)?,
        ShimCommand::Uninstall { .. } => uninstall_links(&dir, &executable)?,
        ShimCommand::Status { .. } => {
            for name in RUNNERS {
                let path = dir.join(name);
                let state = match std::fs::symlink_metadata(&path) {
                    Ok(_) if owned_link(&path, &executable) => "installed",
                    Ok(_) => "other",
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => "missing",
                    Err(error) => {
                        return Err(error).with_context(|| format!("inspect {}", path.display()));
                    }
                };
                println!("{name}\t{state}");
            }
        }
    }
    Ok(0)
}

fn owned_link(path: &Path, executable: &Path) -> bool {
    path.read_link().is_ok_and(|target| target == executable)
}

fn install_links(dir: &Path, executable: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let dir = dir.canonicalize()?;
    for name in RUNNERS {
        let path = dir.join(name);
        if std::fs::symlink_metadata(&path).is_ok() {
            ensure!(
                owned_link(&path, executable),
                "{} already exists",
                path.display()
            );
        }
    }
    for name in RUNNERS {
        let path = dir.join(name);
        match symlink(executable, &path) {
            Ok(()) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && owned_link(&path, executable) => {}
            Err(error) => return Err(error).with_context(|| format!("install {}", path.display())),
        }
    }
    println!("{}", dir.display());
    Ok(())
}

fn uninstall_links(dir: &Path, executable: &Path) -> anyhow::Result<()> {
    for name in RUNNERS {
        let path = dir.join(name);
        if owned_link(&path, executable)
            && let Err(error) = std::fs::remove_file(&path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            return Err(error).with_context(|| format!("remove {}", path.display()));
        }
    }
    Ok(())
}

pub(crate) fn invocation() -> Option<(String, Vec<OsString>)> {
    let mut args = std::env::args_os();
    let argv0 = PathBuf::from(args.next()?);
    let name = argv0.file_name()?.to_str()?;
    RUNNERS
        .contains(&name)
        .then(|| (name.into(), args.collect()))
}

pub(crate) fn dispatch(name: &str, args: Vec<OsString>) -> anyhow::Result<i32> {
    let depth = match std::env::var(DEPTH_ENV) {
        Ok(value) => value
            .parse::<u8>()
            .context("invalid shim recursion depth")?,
        Err(std::env::VarError::NotPresent) => 0,
        Err(error) => return Err(error).context("invalid shim recursion depth"),
    };
    ensure!(depth < 4, "shim recursion limit reached for {name}");
    let program = locate_real_runner(name, &std::env::current_exe()?)?;
    let cwd = std::env::current_dir()?;
    let nested = std::env::var("TINYCORGI_LEASE").is_ok_and(|id| LeaseId::try_new(id).is_ok());
    let utf8 = args
        .iter()
        .map(|arg| arg.to_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>();
    let Some(raw_args) = utf8.filter(|args| !nested && managed_invocation(name, args)) else {
        return Ok(exec_runner(&program, args, &cwd, depth + 1));
    };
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
        origin: IngressOrigin::DirectShim,
        shim_depth: Some(depth + 1),
    }))
}

fn locate_real_runner(name: &str, executable: &Path) -> anyhow::Result<PathBuf> {
    let identity = executable.metadata()?;
    path_directories()
        .into_iter()
        .map(|dir| dir.join(name))
        .find(|candidate| {
            is_executable_file(candidate)
                && candidate
                    .metadata()
                    .is_ok_and(|file| file.dev() != identity.dev() || file.ino() != identity.ino())
        })
        .with_context(|| {
            format!("could not find a real {name} executable on absolute PATH entries")
        })
}

fn managed_invocation(name: &str, args: &[String]) -> bool {
    if args
        .iter()
        .take_while(|arg| arg.as_str() != "--")
        .any(|arg| matches!(arg.as_str(), "-h" | "--help" | "--version"))
    {
        return false;
    }
    let mut command = args
        .iter()
        .take_while(|arg| !arg.starts_with('-'))
        .map(String::as_str)
        .filter(|arg| !arg.starts_with('+'));
    match (name, command.next()) {
        ("cargo", Some("nextest")) => matches!(command.next(), Some("run" | "archive")),
        ("cargo", Some("build" | "check" | "clippy" | "test" | "bench" | "run" | "doc"))
        | ("cargo-nextest", Some("run" | "archive"))
        | ("vitest", Some("run")) => true,
        ("pytest", _) => !args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "--fixtures" | "--fixtures-per-test" | "--collect-only" | "--co"
            )
        }),
        _ => false,
    }
}

pub(crate) fn exec_runner<I, S>(program: &Path, args: I, cwd: &Path, depth: u8) -> i32
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let error = std::process::Command::new(program)
        .args(args)
        .current_dir(cwd)
        .env(DEPTH_ENV, depth.to_string())
        .exec();
    eprintln!(
        "[tinycorgi] failed to execute {}: {error}",
        program.display()
    );
    127
}
