//! `tinycorgi exec [--detached]` and the detached job runner behind `submit` and `tinycorgi mcp`.
//!
//! Detached execution keeps `INV-01` intact: the client process submits the workload to the
//! daemon and spawns the contained child itself, while the daemon only schedules and grants
//! leases. The detached runner is the same executor as a foreground `tinycorgi run`, started in
//! its own session with stdout/stderr redirected to the job's bounded log, so a coding agent can
//! stop waiting (`Bounded Wait`) and resume with `tinycorgi_wait`.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, bail};
use clap::{Args, ValueEnum};
use tinycorgi_core::platform::process_start_time;
use tinycorgi_protocol::{IngressOrigin, Priority, SessionId};

use crate::cmd::run::RunArgs;
use crate::config::load_host_config;
use crate::executor::{ExecutionRequest, LaunchMode, execute_managed_command};
use crate::jobs::{JobState, JobStore, bounded_wait_sec, current_session, new_job_id, trim_log};

/// How often the detached runner enforces the log cap.
const LOG_TRIM_INTERVAL: Duration = Duration::from_millis(500);

/// Ingress paths a detached runner can report to the daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum DetachedOrigin {
    /// Submitted from the CLI (`exec --detached`, `submit`).
    CliRun,
    /// Submitted from the native MCP server (`tinycorgi_run`).
    McpServer,
}

impl From<DetachedOrigin> for IngressOrigin {
    fn from(value: DetachedOrigin) -> Self {
        match value {
            DetachedOrigin::CliRun => Self::CliRun,
            DetachedOrigin::McpServer => Self::McpServer,
        }
    }
}

/// CLI flags for `tinycorgi exec [--detached] -- <command> [args...]`.
#[derive(Debug, Args)]
pub struct ExecArgs {
    /// Return immediately with a job identifier instead of waiting for the workload.
    #[arg(long)]
    pub detached: bool,
    /// Internal: job directory of a detached runner process.
    #[arg(long, hide = true)]
    pub job_dir: Option<PathBuf>,
    /// Internal: ingress path the detached runner reports to the daemon.
    #[arg(long, hide = true, value_enum)]
    pub origin: Option<DetachedOrigin>,
    #[command(flatten)]
    pub run: RunArgs,
}

/// Everything a detached submission needs; shared by `exec --detached`, `submit`, and MCP.
pub(crate) struct DetachedRequest {
    /// Program and arguments (`command[0]` is the executable).
    pub command: Vec<String>,
    /// Working directory for the workload and its fingerprint.
    pub cwd: PathBuf,
    /// Scheduling priority class.
    pub priority: Option<Priority>,
    /// Exclusive lock keys requested for the workload.
    pub locks: Vec<String>,
    /// Upper bound on worker count.
    pub max_workers: Option<u32>,
    /// Optional daemon IPC endpoint override.
    pub socket: Option<PathBuf>,
    /// Optional host config TOML override.
    pub config: Option<PathBuf>,
    /// Disable automatic daemon startup in the detached runner.
    pub no_autostart: bool,
    /// Optional registry root override (`--jobs-dir`).
    pub jobs_dir: Option<PathBuf>,
    /// Ingress path reported to the daemon.
    pub origin: DetachedOrigin,
    /// Session that owns the job; submitter-resolved when it already knows its identity.
    pub session: Option<SessionId>,
}

/// Runs the command in the foreground or hands it to a detached runner.
pub async fn execute(args: ExecArgs) -> anyhow::Result<i32> {
    if let Some(job_dir) = args.job_dir.clone() {
        return run_detached_runner(args, &job_dir).await;
    }
    if !args.detached {
        return crate::cmd::run::execute(args.run).await;
    }
    let cwd = std::env::current_dir().context("resolve the working directory")?;
    let state = submit_detached(&DetachedRequest {
        command: args.run.command,
        cwd,
        priority: args.run.priority.map(Priority::from),
        locks: args.run.locks,
        max_workers: args.run.max_workers,
        socket: args.run.socket,
        config: args.run.config,
        no_autostart: args.run.no_autostart,
        jobs_dir: None,
        origin: DetachedOrigin::CliRun,
        session: None,
    })?;
    println!("{}", state.job_id);
    Ok(0)
}

/// Creates the job directory and starts a detached runner for `request`.
pub(crate) fn submit_detached(request: &DetachedRequest) -> anyhow::Result<JobState> {
    let Some(program) = request
        .command
        .first()
        .filter(|program| !program.is_empty())
    else {
        bail!("a detached job needs a non-empty command");
    };
    if program.contains('\0') {
        bail!("a detached job command must not contain NUL bytes");
    }
    if !request.cwd.is_dir() {
        bail!(
            "detached job working directory {} does not exist",
            request.cwd.display()
        );
    }
    let store = JobStore::resolve(request.jobs_dir.as_deref());
    let session = request
        .session
        .clone()
        .unwrap_or_else(|| current_session(&request.cwd));
    let job_id = new_job_id();
    let state = JobState::queued(
        job_id.clone(),
        &session,
        request.command.clone(),
        request.cwd.clone(),
    );
    store.create(&state)?;
    let log = store.open_log(&job_id)?;
    match spawn_runner(&store, &state, &session, request, log) {
        Ok(child) => {
            reap_in_background(child);
            store.load(&job_id)
        }
        Err(error) => {
            let _ = std::fs::remove_dir_all(store.job_dir(&job_id));
            Err(error).with_context(|| format!("start the detached runner for job {job_id}"))
        }
    }
}

/// Starts a runner in its own session with the job log wired to stdout and stderr.
fn spawn_runner(
    store: &JobStore,
    state: &JobState,
    session: &SessionId,
    request: &DetachedRequest,
    log: std::fs::File,
) -> anyhow::Result<Child> {
    let exe = std::env::current_exe().context("resolve the tinycorgi executable")?;
    let stderr = log.try_clone().context("duplicate the job log handle")?;
    let mut command = Command::new(exe);
    command
        .arg("exec")
        .arg("--job-dir")
        .arg(store.job_dir(&state.job_id))
        .arg("--origin")
        .arg(origin_name(request.origin));
    if let Some(socket) = &request.socket {
        command
            .arg("--socket")
            .arg(resolve_socket_override(socket)?);
    }
    if let Some(config) = &request.config {
        command.arg("--config").arg(std::path::absolute(config)?);
    }
    if request.no_autostart {
        command.arg("--no-autostart");
    }
    if let Some(priority) = request.priority {
        command.arg("--priority").arg(priority_name(priority));
    }
    if let Some(max_workers) = request.max_workers {
        command.arg("--max-workers").arg(max_workers.to_string());
    }
    for lock in &request.locks {
        command.arg("--lock").arg(lock);
    }
    command.arg("--").args(&state.command);
    command
        .current_dir(&state.cwd)
        .env("TINYCORGI_SESSION", session.as_str())
        .env("TINYCORGI_SESSION_ID", session.as_str())
        .env_remove("TINYCORGI_LEASE")
        .env_remove("TINYCORGI_LEASE_OWNER_PID")
        .env_remove("TINYCORGI_LEASE_OWNER_START")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr));
    detach_session(&mut command);
    command.spawn().context("spawn the detached runner")
}

fn resolve_socket_override(path: &Path) -> std::io::Result<PathBuf> {
    #[cfg(windows)]
    if path.as_os_str().to_string_lossy().starts_with(r"\\.\pipe\") {
        return Ok(path.to_owned());
    }
    std::path::absolute(path)
}

/// Reaps the detached runner so a long-lived MCP server accumulates no zombie processes.
fn reap_in_background(mut child: Child) {
    let spawned = std::thread::Builder::new()
        .name("tinycorgi-job-reaper".to_owned())
        .spawn(move || {
            let _ = child.wait();
        });
    if let Err(error) = spawned {
        tracing::warn!(%error, "detached runner reaper thread unavailable");
    }
}

#[cfg(unix)]
fn detach_session(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    // SAFETY: `setsid()` is async-signal-safe and detaches the runner from the caller's terminal.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(windows)]
fn detach_session(command: &mut Command) {
    use std::os::windows::process::CommandExt;
    const DETACHED_PROCESS: u32 = 0x0000_0008;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    command.creation_flags(DETACHED_PROCESS | CREATE_NO_WINDOW);
}

/// Runs one detached job inside its own process: refresh the snapshot, execute, trim the log.
async fn run_detached_runner(args: ExecArgs, job_dir: &Path) -> anyhow::Result<i32> {
    let job_id = job_dir
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .with_context(|| format!("job directory {} has no identifier", job_dir.display()))?
        .to_owned();
    let store = JobStore::at_job_dir(job_dir)?;
    let pid = std::process::id();
    store.update(&job_id, |state| {
        state.runner_pid = pid;
        state.runner_start_time = process_start_time(pid).unwrap_or(0);
    })?;

    let trimmer = LogTrimmer::start(&store, &job_id, args.run.config.as_deref());
    let outcome = execute_job(&args, &store, &job_id).await;
    let exit_code = match outcome {
        Ok(code) => code,
        Err(error) => {
            eprintln!("[tinycorgi] detached job {job_id} failed: {error:#}");
            1
        }
    };
    if let Some(trimmer) = trimmer {
        trimmer.stop().await;
    }
    store.update(&job_id, |state| state.finish(Some(exit_code)))?;
    Ok(exit_code)
}

async fn execute_job(args: &ExecArgs, store: &JobStore, job_id: &str) -> anyhow::Result<i32> {
    let state = store.load(job_id)?;
    let (program, raw_args) = state
        .command
        .split_first()
        .context("detached job has an empty command")?;
    let request = ExecutionRequest {
        program: PathBuf::from(program),
        raw_args: raw_args.to_vec(),
        cwd: state.cwd.clone(),
        priority: args.run.priority.map(Priority::from),
        locks: args.run.locks.clone(),
        no_autostart: args.run.no_autostart,
        socket: args.run.socket.clone(),
        config: args.run.config.clone(),
        max_workers: args.run.max_workers,
        origin: args.origin.unwrap_or(DetachedOrigin::CliRun).into(),
        launch: LaunchMode::Direct,
        shim_depth: None,
        job_dir: Some(store.job_dir(job_id)),
    };
    execute_managed_command(request).await
}

/// Periodic ring-buffer enforcement for one job log.
struct LogTrimmer {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl LogTrimmer {
    /// Starts trimming when the host policy configures a non-zero log cap.
    fn start(store: &JobStore, job_id: &str, config: Option<&Path>) -> Option<Self> {
        let cap = load_host_config(config).ok()?.policy.max_log_bytes_per_job;
        if cap == 0 {
            return None;
        }
        let path = store.log_path(job_id);
        let stop = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let stop = Arc::clone(&stop);
            async move {
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(LOG_TRIM_INTERVAL).await;
                    if let Err(error) = trim_log(&path, cap) {
                        tracing::debug!(path = %path.display(), %error, "job log trim failed");
                    }
                }
            }
        });
        Some(Self { stop, task })
    }

    /// Stops periodic trimming and performs the final trim.
    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.task.await;
    }
}

/// Prints a submitted job together with the follow-up command an agent should use.
pub(crate) fn describe_submission(state: &JobState, store: &JobStore) -> String {
    format!(
        "[tinycorgi] submitted {} ({}) log={} next=\"tinycorgi wait --wait-sec {} {}\"",
        state.job_id,
        state.status.as_str(),
        store.log_path(&state.job_id).display(),
        bounded_wait_sec(None),
        state.job_id
    )
}

fn priority_name(priority: Priority) -> &'static str {
    match priority {
        Priority::Interactive => "interactive",
        Priority::Normal => "normal",
        Priority::Background => "background",
    }
}

fn origin_name(origin: DetachedOrigin) -> &'static str {
    match origin {
        DetachedOrigin::CliRun => "cli-run",
        DetachedOrigin::McpServer => "mcp-server",
    }
}
