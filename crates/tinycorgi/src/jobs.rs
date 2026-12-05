//! Detached job workspace shared by `exec --detached`, `submit`, `wait`, and `tinycorgi mcp`.
//!
//! A detached job owns `~/.tinycorgi/jobs/<job_id>/` with a `state.json` snapshot and a bounded
//! `output.log`. The detached runner is the only writer of its own state file, so callers read
//! immutable snapshots through this module; the directory is the job registry that outlives the
//! submitting CLI or MCP server.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use tinycorgi_protocol::{LeaseId, SessionId};

/// Environment variable naming the root that holds detached job directories.
pub(crate) const JOBS_DIR_ENV: &str = "TINYCORGI_JOBS_DIR";
/// Snapshot file written inside every job directory.
pub(crate) const STATE_FILE: &str = "state.json";
/// Bounded log file written inside every job directory.
pub(crate) const LOG_FILE: &str = "output.log";
/// Default bounded wait for `tinycorgi_wait` and `tinycorgi_wait(job_id)` continuations.
pub(crate) const DEFAULT_WAIT_SEC: u32 = 45;
/// Hard wait ceiling that keeps every MCP tool call below hosted client timeouts.
pub(crate) const MAX_WAIT_SEC: u32 = 50;
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(100);
const TAIL_SCAN_BYTES: u64 = 64 * 1024;
const MAX_TAIL_LINES: usize = 2000;
/// Fraction of the log cap retained after a ring trim, so trimming stays amortized.
const TRIM_KEEP_DIVISOR: u64 = 2;
/// Exit code recorded when a cancelled queued job never got to report its own code (`128 + SIGTERM`).
pub(crate) const CANCELLED_EXIT_CODE: i32 = 143;
const CANCEL_REQUEST: &str = "cancel.requested";

/// Lifecycle of a detached job as recorded in its `state.json` snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum JobStatus {
    /// Waiting in the daemon admission queue; no lease exists yet.
    Queued,
    /// A lease was granted and the contained workload is running.
    Running,
    /// The workload exited with status 0.
    Completed,
    /// The workload failed, was cancelled, or the runner could not start it.
    Failed,
}

impl JobStatus {
    /// Returns `true` once the job can no longer change state.
    pub(crate) const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }

    /// Wire name reported to MCP clients and CLI output.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Running => "RUNNING",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
        }
    }
}

/// One detached job's durable snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct JobState {
    /// Client-generated identifier that also names the job directory.
    pub job_id: String,
    /// Owning session; only this session may cancel the job.
    pub session_id: String,
    /// Program and arguments as submitted (`command[0]` is the executable).
    pub command: Vec<String>,
    /// Working directory the workload was submitted from.
    pub cwd: PathBuf,
    /// Current lifecycle stage.
    pub status: JobStatus,
    /// Daemon lease identifier once the job left the queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    /// PID of the detached runner, used to cancel a job that is still queued.
    #[serde(default)]
    pub runner_pid: u32,
    /// Detached runner start time, guarding cancellation against PID reuse.
    #[serde(default)]
    pub runner_start_time: u64,
    /// Unix timestamp in seconds when the job was submitted.
    pub created_at_unix_s: i64,
    /// Unix timestamp in seconds of the last snapshot write.
    pub updated_at_unix_s: i64,
    /// Unix timestamp in seconds when the lease was granted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_unix_s: Option<i64>,
    /// Unix timestamp in seconds when the workload stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_unix_s: Option<i64>,
    /// Workload exit code; signal terminations report `128 + signal`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

impl JobState {
    /// Builds the initial `QUEUED` snapshot for a freshly submitted job.
    pub(crate) fn queued(
        job_id: String,
        session: &SessionId,
        command: Vec<String>,
        cwd: PathBuf,
    ) -> Self {
        let now = unix_timestamp_secs();
        Self {
            job_id,
            session_id: session.as_str().to_owned(),
            command,
            cwd,
            status: JobStatus::Queued,
            lease_id: None,
            runner_pid: 0,
            runner_start_time: 0,
            created_at_unix_s: now,
            updated_at_unix_s: now,
            started_at_unix_s: None,
            finished_at_unix_s: None,
            exit_code: None,
        }
    }

    /// Applies a terminal transition; the caller decides the status from the exit code.
    pub(crate) fn finish(&mut self, exit_code: Option<i32>) {
        self.status = if exit_code == Some(0) {
            JobStatus::Completed
        } else {
            JobStatus::Failed
        };
        self.exit_code = exit_code;
        self.finished_at_unix_s = Some(unix_timestamp_secs());
    }

    /// Seconds since the job started running, or since submission while it is still queued.
    pub(crate) fn elapsed_sec(&self) -> u64 {
        let since = self.started_at_unix_s.unwrap_or(self.created_at_unix_s);
        u64::try_from(unix_timestamp_secs().saturating_sub(since)).unwrap_or(0)
    }
}

/// Root directory of the detached job registry.
#[derive(Debug, Clone)]
pub(crate) struct JobStore {
    root: PathBuf,
}

impl JobStore {
    /// Resolves the registry root from `--jobs-dir`, `$TINYCORGI_JOBS_DIR`, or the state directory.
    pub(crate) fn resolve(explicit: Option<&Path>) -> Self {
        let root = explicit.map_or_else(default_jobs_root, Path::to_path_buf);
        let root = std::path::absolute(&root).unwrap_or(root);
        Self { root }
    }

    /// Returns the registry root so callers can forward it to a detached runner.
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// Derives a store from one job directory so a detached runner can update its own snapshot.
    pub(crate) fn at_job_dir(job_dir: &Path) -> anyhow::Result<Self> {
        let root = job_dir
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .with_context(|| format!("job directory {} has no parent", job_dir.display()))?;
        Ok(Self {
            root: root.to_path_buf(),
        })
    }

    /// Directory that holds one job's snapshot and log.
    pub(crate) fn job_dir(&self, job_id: &str) -> PathBuf {
        self.root.join(job_id)
    }

    /// Bounded log file of one job.
    pub(crate) fn log_path(&self, job_id: &str) -> PathBuf {
        self.job_dir(job_id).join(LOG_FILE)
    }

    /// Creates the private job directory, its initial snapshot, and its log file.
    pub(crate) fn create(&self, state: &JobState) -> anyhow::Result<()> {
        if !valid_job_id(&state.job_id) {
            bail!("invalid job identifier {:?}", state.job_id);
        }
        let dir = self.job_dir(&state.job_id);
        let registry_error = |error: std::io::Error, action: &str, path: &Path| {
            let error = if error.kind() == std::io::ErrorKind::PermissionDenied {
                anyhow::Error::new(error).context(
                    "choose a writable registry with --jobs-dir for MCP, wait, or logs, \
                     or set TINYCORGI_JOBS_DIR",
                )
            } else {
                anyhow::Error::new(error)
            };
            error.context(format!("{action} {}", path.display()))
        };
        fs::create_dir_all(&self.root)
            .map_err(|error| registry_error(error, "create job registry", &self.root))?;
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder
            .create(&dir)
            .map_err(|error| registry_error(error, "create job directory", &dir))?;
        let setup = write_state(&dir, state).and_then(|()| open_log(&dir).map(|_| ()));
        if setup.is_err() {
            let _ = fs::remove_dir_all(&dir);
        }
        setup
    }

    /// Reads the latest snapshot, failing when the job is unknown.
    pub(crate) fn load(&self, job_id: &str) -> anyhow::Result<JobState> {
        if !valid_job_id(job_id) {
            bail!("invalid job identifier {job_id:?}");
        }
        read_state(&self.job_dir(job_id))
            .with_context(|| format!("no detached job {job_id} under {}", self.root.display()))
    }

    /// Applies `change` to the current snapshot and writes it back atomically.
    pub(crate) fn update(
        &self,
        job_id: &str,
        change: impl FnOnce(&mut JobState),
    ) -> anyhow::Result<JobState> {
        let mut state = self.load(job_id)?;
        change(&mut state);
        state.updated_at_unix_s = unix_timestamp_secs();
        write_state(&self.job_dir(job_id), &state)?;
        Ok(state)
    }

    /// Opens (creating when absent) the job's log for appending with private permissions.
    pub(crate) fn open_log(&self, job_id: &str) -> anyhow::Result<File> {
        open_log(&self.job_dir(job_id))
    }

    /// Reads the last `lines` complete lines of the job log, bounded by scan size.
    pub(crate) fn tail_log(&self, job_id: &str, lines: usize) -> anyhow::Result<String> {
        let path = self.log_path(job_id);
        tail_lines(&path, lines).with_context(|| format!("read job log {}", path.display()))
    }

    /// Requests cancellation after the caller has verified session ownership.
    pub(crate) fn request_cancel(&self, state: &JobState) -> std::io::Result<()> {
        let path = self.job_dir(&state.job_id).join(CANCEL_REQUEST);
        match OpenOptions::new().write(true).create_new(true).open(path) {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Polls the snapshot until the job reaches a terminal state or `timeout` elapses.
    pub(crate) async fn wait(&self, job_id: &str, timeout: Duration) -> anyhow::Result<JobState> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let state = self.load(job_id)?;
            if state.status.is_terminal() {
                return Ok(state);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(state);
            }
            tokio::time::sleep(WAIT_POLL_INTERVAL.min(deadline - now)).await;
        }
    }
}

/// Clamps a requested bounded wait to the MCP ceiling, defaulting to [`DEFAULT_WAIT_SEC`].
pub(crate) fn bounded_wait_sec(requested: Option<u32>) -> u32 {
    requested.unwrap_or(DEFAULT_WAIT_SEC).min(MAX_WAIT_SEC)
}

/// Clamps a requested log tail length to a bounded, non-zero line count.
pub(crate) fn bounded_tail_lines(requested: Option<u32>) -> usize {
    usize::try_from(
        requested
            .unwrap_or(100)
            .clamp(1, u32::try_from(MAX_TAIL_LINES).unwrap_or(2000)),
    )
    .unwrap_or(100)
}

/// Generates a directory-safe job identifier (`tc_<pid>_<millis>_<seq>`).
pub(crate) fn new_job_id() -> String {
    static SEQUENCE: AtomicU32 = AtomicU32::new(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis());
    format!("tc_{:x}_{millis:x}_{sequence:x}", std::process::id())
}

/// Accepts only identifiers that stay inside the registry root.
pub(crate) fn valid_job_id(job_id: &str) -> bool {
    !job_id.is_empty()
        && job_id.len() <= 64
        && job_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        && !job_id.starts_with('.')
}

pub(crate) use tinycorgi_core::session::resolve_session as current_session;

/// The detached executor owns its state and handles cancellation through its normal cleanup path.
pub(crate) async fn wait_cancel_request(job_dir: &Path) {
    let marker = job_dir.join(CANCEL_REQUEST);
    while tokio::fs::metadata(&marker).await.is_err() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Records the granted lease on the runner's own job snapshot (`S3.2` executor hook).
///
/// Best effort: a job snapshot that cannot be updated never changes the workload outcome.
pub(crate) fn record_grant(job_dir: Option<&Path>, lease_id: &LeaseId) {
    let Some(dir) = job_dir else {
        return;
    };
    let result = read_state(dir).and_then(|mut state| {
        state.lease_id = Some(lease_id.as_str().to_owned());
        state.status = JobStatus::Running;
        state.started_at_unix_s = Some(state.started_at_unix_s.unwrap_or_else(unix_timestamp_secs));
        state.updated_at_unix_s = unix_timestamp_secs();
        write_state(dir, &state)
    });
    if let Err(error) = result {
        tracing::debug!(job_dir = %dir.display(), %error, "detached grant snapshot write failed");
    }
}

/// Keeps one job log under `cap` bytes by retaining its most recent half (`ring buffer`).
///
/// The workload inherits the runner's append-only descriptors, so trimming rewrites the newest
/// bytes in place. A write that lands between the tail read and the truncation is dropped, which
/// is the intended loss profile of a bounded ring buffer.
pub(crate) fn trim_log(path: &Path, cap: usize) -> std::io::Result<bool> {
    if cap == 0 {
        return Ok(false);
    }
    let cap = u64::try_from(cap).unwrap_or(u64::MAX);
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let len = file.metadata()?.len();
    if len <= cap {
        return Ok(false);
    }
    let keep = (cap / TRIM_KEEP_DIVISOR).max(1);
    file.seek(SeekFrom::Start(len - keep))?;
    let mut tail = Vec::with_capacity(usize::try_from(keep).unwrap_or(0));
    (&mut file).take(keep).read_to_end(&mut tail)?;
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&tail)?;
    file.flush()?;
    Ok(true)
}

fn default_jobs_root() -> PathBuf {
    if let Ok(raw) = std::env::var(JOBS_DIR_ENV)
        && !raw.trim().is_empty()
    {
        return PathBuf::from(raw);
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home).join(".tinycorgi").join("jobs");
    }
    #[cfg(windows)]
    if let Ok(local_app_data) = std::env::var("LOCALAPPDATA")
        && !local_app_data.trim().is_empty()
    {
        return PathBuf::from(local_app_data).join("tinycorgi").join("jobs");
    }
    if let Ok(xdg_state) = std::env::var("XDG_STATE_HOME")
        && !xdg_state.trim().is_empty()
    {
        return PathBuf::from(xdg_state).join("tinycorgi").join("jobs");
    }
    std::env::temp_dir().join("tinycorgi-jobs")
}

fn read_state(dir: &Path) -> anyhow::Result<JobState> {
    let path = dir.join(STATE_FILE);
    let raw = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&raw).with_context(|| format!("parse {}", path.display()))
}

/// Replaces the snapshot atomically so readers never observe a partially written file.
///
/// The rename is enough for the single-writer contract; a job snapshot is not worth an `fsync`
/// per lifecycle transition, and forcing one makes every transition wait on disk pressure.
fn write_state(dir: &Path, state: &JobState) -> anyhow::Result<()> {
    let target = dir.join(STATE_FILE);
    let temp = dir.join(format!("{STATE_FILE}.tmp"));
    let bytes = serde_json::to_vec_pretty(state)?;
    {
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&temp)
            .with_context(|| format!("open {}", temp.display()))?;
        file.write_all(&bytes)?;
    }
    fs::rename(&temp, &target).with_context(|| format!("replace {}", target.display()))?;
    Ok(())
}

fn open_log(dir: &Path) -> anyhow::Result<File> {
    let path = dir.join(LOG_FILE);
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(&path)
        .with_context(|| format!("open job log {}", path.display()))
}

fn tail_lines(path: &Path, lines: usize) -> anyhow::Result<String> {
    let lines = lines.clamp(1, MAX_TAIL_LINES);
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(String::new()),
        Err(error) => return Err(error.into()),
    };
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(String::new());
    }
    let scan = len.min(TAIL_SCAN_BYTES);
    file.seek(SeekFrom::Start(len - scan))?;
    let mut buffer = Vec::with_capacity(usize::try_from(scan).unwrap_or(0));
    file.take(scan).read_to_end(&mut buffer)?;
    let mut text = String::from_utf8_lossy(&buffer).into_owned();
    if scan < len
        && let Some(newline) = text.find('\n')
    {
        text.drain(..=newline);
    }
    let tail: Vec<&str> = text.lines().rev().take(lines).collect();
    let mut bounded: String = tail.into_iter().rev().collect::<Vec<_>>().join("\n");
    if !bounded.is_empty() {
        bounded.push('\n');
    }
    Ok(bounded)
}

fn unix_timestamp_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

    fn store() -> (tempfile::TempDir, JobStore) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = JobStore::resolve(Some(tmp.path()));
        (tmp, store)
    }

    #[test]
    fn bounded_wait_defaults_to_45_and_never_exceeds_50() {
        assert_eq!(bounded_wait_sec(None), 45);
        assert_eq!(bounded_wait_sec(Some(1)), 1);
        assert_eq!(bounded_wait_sec(Some(0)), 0);
        assert_eq!(bounded_wait_sec(Some(50)), 50);
        assert_eq!(bounded_wait_sec(Some(u32::MAX)), 50);
    }

    #[test]
    fn job_state_round_trips_and_finishes_from_the_exit_code() {
        let (_tmp, store) = store();
        let session = SessionId::try_new("test-session").expect("session");
        let state = JobState::queued(
            new_job_id(),
            &session,
            vec!["cargo".to_owned(), "test".to_owned()],
            PathBuf::from("."),
        );
        assert_eq!(state.status, JobStatus::Queued);
        store.create(&state).expect("create job");
        let loaded = store.load(&state.job_id).expect("load job");
        assert_eq!(loaded.session_id, "test-session");
        assert_eq!(loaded.status, JobStatus::Queued);

        let running = store
            .update(&state.job_id, |state| {
                state.status = JobStatus::Running;
                state.lease_id = Some("tc_00000001".to_owned());
                state.started_at_unix_s = Some(state.created_at_unix_s);
            })
            .expect("update job");
        assert_eq!(running.status, JobStatus::Running);
        assert!(!running.status.is_terminal());

        let finished = store
            .update(&state.job_id, |state| state.finish(Some(0)))
            .expect("finish job");
        assert_eq!(finished.status, JobStatus::Completed);
        assert!(finished.status.is_terminal());
        assert_eq!(finished.exit_code, Some(0));
        assert!(finished.finished_at_unix_s.is_some());
    }

    #[test]
    fn job_identifiers_cannot_escape_the_registry_root() {
        assert!(valid_job_id("tc_1_2_3"));
        assert!(!valid_job_id("../escape"));
        assert!(!valid_job_id("with/slash"));
        assert!(!valid_job_id(".hidden"));
        assert!(!valid_job_id(""));
        assert!(!valid_job_id(&"a".repeat(65)));
    }

    #[test]
    fn trim_log_keeps_the_most_recent_bytes() {
        let (_tmp, store) = store();
        let state = JobState::queued(
            new_job_id(),
            &SessionId::try_new("test-session").expect("session"),
            vec!["echo".to_owned()],
            PathBuf::from("."),
        );
        store.create(&state).expect("create job");
        let path = store.log_path(&state.job_id);
        {
            let mut log = OpenOptions::new().append(true).open(&path).expect("append");
            let payload = "x".repeat(8192);
            log.write_all(payload.as_bytes()).expect("write log");
            log.write_all(b"tail-marker\n").expect("write marker");
        }
        assert!(trim_log(&path, 4096).expect("trim log"));
        let trimmed = fs::read(&path).expect("read trimmed log");
        assert!(
            trimmed.len() <= 4096,
            "log stays bounded: {}",
            trimmed.len()
        );
        assert!(
            trimmed.ends_with(b"tail-marker\n"),
            "the newest bytes survive the ring trim"
        );
        assert!(!trim_log(&path, 0).expect("cap 0 disables trimming"));
    }

    #[test]
    fn tail_log_reads_the_last_lines_of_a_large_log() {
        let (_tmp, store) = store();
        let state = JobState::queued(
            new_job_id(),
            &SessionId::try_new("test-session").expect("session"),
            vec!["echo".to_owned()],
            PathBuf::from("."),
        );
        store.create(&state).expect("create job");
        let path = store.log_path(&state.job_id);
        let mut body = String::new();
        for index in 0..5000 {
            writeln!(body, "line-{index}").expect("format into the fixture body");
        }
        fs::write(&path, &body).expect("write log");
        let tail = store.tail_log(&state.job_id, 3).expect("tail log");
        assert_eq!(tail, "line-4997\nline-4998\nline-4999\n");
        let lines: Vec<&str> = body.lines().collect();
        let expected = lines[lines.len() - 100..].join("\n") + "\n";
        assert_eq!(
            store.tail_log(&state.job_id, 100).expect("tail log"),
            expected
        );
    }

    #[test]
    fn unknown_job_error_names_the_identifier() {
        let (_tmp, store) = store();
        let error = store.load("tc_missing").expect_err("unknown job");
        assert!(format!("{error:#}").contains("tc_missing"));
    }
}
