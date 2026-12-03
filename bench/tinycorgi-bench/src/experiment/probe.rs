//! Real Git status + 64 KiB read/parse + 4 KiB fsync interactive latency probe (`docs/BENCHMARKS_AND_TESTING.md` §3).

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::Serialize;

const PROBE_REPO_DIRS: usize = 100;
const PROBE_FILES_PER_DIR: usize = 100;
pub(crate) const PROBE_REPO_FILE_COUNT: usize = PROBE_REPO_DIRS * PROBE_FILES_PER_DIR;
const PROBE_PARSE_BYTES: usize = 64 * 1024;
const PROBE_FSYNC_BYTES: usize = 4 * 1024;

/// Dedicated temporary workspace holding the 10,000-file Git repository, 64 KiB source file,
/// and 4 KiB fsync scratch path used by the interactive latency probe.
pub(crate) struct GitIoProbeEnv {
    _root: tempfile::TempDir,
    repo_dir: PathBuf,
    parse_file: PathBuf,
    fsync_file: PathBuf,
    git_bin: PathBuf,
}

/// Summary statistics for one interactive Git + I/O probe run.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct GitIoProbeSummary {
    pub samples: usize,
    pub failed_ticks: u32,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub git_p95_ms: f64,
    pub io_p95_ms: f64,
    pub scheduling_p95_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ProbeTickRecord {
    pub total_ms: f64,
    pub git_ms: f64,
    pub io_ms: f64,
    pub scheduling_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_ms: Option<u64>,
    pub ok: bool,
}

impl GitIoProbeEnv {
    /// Initializes a 10,000-file committed Git repository + 64 KiB read/parse fixture.
    pub(crate) fn create() -> anyhow::Result<Self> {
        let git_bin = resolve_git_bin()?;
        let root = tempfile::Builder::new()
            .prefix("tinycorgi_probe_repo_")
            .tempdir()
            .context("create Git+I/O probe tempdir")?;
        let repo_dir = root.path().join("repo_10k");
        fs::create_dir_all(&repo_dir).context("create 10k probe repo dir")?;

        populate_10k_files(&repo_dir)?;
        init_and_commit_repo(&git_bin, &repo_dir)?;

        let parse_file = root.path().join("source_64k.rs");
        let mut parse_buf = Vec::with_capacity(PROBE_PARSE_BYTES);
        while parse_buf.len() < PROBE_PARSE_BYTES {
            parse_buf.extend_from_slice(
                b"pub fn probe_parse_line(idx: usize) -> usize { idx.wrapping_mul(31) ^ 0x5A }\n",
            );
        }
        parse_buf.truncate(PROBE_PARSE_BYTES);
        fs::write(&parse_file, &parse_buf).context("write 64 KiB probe source file")?;

        let fsync_file = root.path().join("scratch_4k.tmp");

        // Warm verification tick ensuring `git status --porcelain` succeeds cleanly.
        let check = run_single_tick(&git_bin, &repo_dir, &parse_file, &fsync_file);
        anyhow::ensure!(
            check.ok,
            "initial Git+I/O probe verification tick failed under {}",
            repo_dir.display()
        );

        Ok(Self {
            _root: root,
            repo_dir,
            parse_file,
            fsync_file,
            git_bin,
        })
    }

    pub(crate) fn spawn_probe(
        self: &Arc<Self>,
        interval: Duration,
        stop_flag: Arc<AtomicBool>,
    ) -> tokio::task::JoinHandle<Vec<ProbeTickRecord>> {
        self.spawn_probe_from(interval, stop_flag, None)
    }

    pub(crate) fn spawn_probe_from(
        self: &Arc<Self>,
        interval: Duration,
        stop_flag: Arc<AtomicBool>,
        start: Option<Instant>,
    ) -> tokio::task::JoinHandle<Vec<ProbeTickRecord>> {
        let env = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let mut records = Vec::new();
            let mut scheduled = Instant::now();
            while !stop_flag.load(Ordering::Relaxed) {
                let lag = scheduled.elapsed();
                let mut tick = run_single_tick(
                    &env.git_bin,
                    &env.repo_dir,
                    &env.parse_file,
                    &env.fsync_file,
                );
                tick.scheduling_ms = lag.as_secs_f64() * 1000.0;
                tick.finished_ms = start
                    .map(|start| u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX));
                records.push(tick);
                // Record one overdue tick after an overrun, then resume the normal cadence.
                if lag >= interval {
                    scheduled = Instant::now();
                }
                scheduled += interval;
                std::thread::sleep(scheduled.saturating_duration_since(Instant::now()));
            }
            records
        })
    }

    pub(crate) async fn measure_idle_baseline(
        self: &Arc<Self>,
        window: Duration,
        interval: Duration,
    ) -> crate::IdleBaseline {
        let stop_flag = Arc::new(AtomicBool::new(false));
        let handle = self.spawn_probe(interval, Arc::clone(&stop_flag));
        tokio::time::sleep(window).await;
        stop_flag.store(true, Ordering::Relaxed);
        let records = handle.await.unwrap_or_default();
        let totals: Vec<f64> = records
            .iter()
            .filter(|r| r.ok)
            .map(|r| r.total_ms)
            .collect();
        crate::IdleBaseline {
            window_ms: u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
            samples: totals.len(),
            p50_ms: crate::percentile_f64(&totals, 0.50),
            p95_ms: crate::percentile_f64(&totals, 0.95),
            p99_ms: crate::percentile_f64(&totals, 0.99),
        }
    }
}

pub(crate) fn summarize_probe_ticks(records: &[ProbeTickRecord]) -> GitIoProbeSummary {
    let totals: Vec<f64> = records
        .iter()
        .filter(|r| r.ok)
        .map(|r| r.total_ms)
        .collect();
    let gits: Vec<f64> = records.iter().filter(|r| r.ok).map(|r| r.git_ms).collect();
    let ios: Vec<f64> = records.iter().filter(|r| r.ok).map(|r| r.io_ms).collect();
    let scheduling: Vec<f64> = records.iter().map(|r| r.scheduling_ms).collect();
    let failed_ticks = u32::try_from(records.iter().filter(|r| !r.ok).count()).unwrap_or(u32::MAX);

    GitIoProbeSummary {
        samples: totals.len(),
        failed_ticks,
        p50_ms: crate::percentile_f64(&totals, 0.50),
        p95_ms: crate::percentile_f64(&totals, 0.95),
        p99_ms: crate::percentile_f64(&totals, 0.99),
        git_p95_ms: crate::percentile_f64(&gits, 0.95),
        io_p95_ms: crate::percentile_f64(&ios, 0.95),
        scheduling_p95_ms: crate::percentile_f64(&scheduling, 0.95),
    }
}

fn run_single_tick(
    git_bin: &Path,
    repo_dir: &Path,
    parse_file: &Path,
    fsync_file: &Path,
) -> ProbeTickRecord {
    let tick_start = Instant::now();

    let git_start = Instant::now();
    let git_ok = Command::new(git_bin)
        .arg("-C")
        .arg(repo_dir)
        .args(["status", "--porcelain"])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    let git_ms = git_start.elapsed().as_secs_f64() * 1000.0;

    let io_start = Instant::now();
    let parse_ok = fs::read(parse_file).is_ok_and(|bytes| {
        let mut lines = 0usize;
        let mut checksum = 0u64;
        for &b in &bytes {
            checksum = checksum.wrapping_add(u64::from(b));
            if b == b'\n' {
                lines += 1;
            }
        }
        std::hint::black_box((lines, checksum));
        !bytes.is_empty()
    });
    let fsync_ok = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(fsync_file)
        .and_then(|mut file| {
            let payload = [0x5Au8; PROBE_FSYNC_BYTES];
            file.write_all(&payload)?;
            file.sync_all()
        })
        .is_ok();
    let io_ms = io_start.elapsed().as_secs_f64() * 1000.0;
    let total_ms = tick_start.elapsed().as_secs_f64() * 1000.0;

    ProbeTickRecord {
        total_ms,
        git_ms,
        io_ms,
        scheduling_ms: 0.0,
        finished_ms: None,
        ok: git_ok && parse_ok && fsync_ok,
    }
}

fn populate_10k_files(repo_dir: &Path) -> anyhow::Result<()> {
    for dir_idx in 0..PROBE_REPO_DIRS {
        let sub = repo_dir.join(format!("pkg_{dir_idx:03}"));
        fs::create_dir_all(&sub)?;
        for file_idx in 0..PROBE_FILES_PER_DIR {
            let file_path = sub.join(format!("mod_{file_idx:03}.rs"));
            let mut f = File::create(&file_path)?;
            writeln!(
                f,
                "pub const ID_{dir_idx}_{file_idx}: usize = {};",
                dir_idx * 1000 + file_idx
            )?;
        }
    }
    Ok(())
}

fn init_and_commit_repo(git_bin: &Path, repo_dir: &Path) -> anyhow::Result<()> {
    run_git(git_bin, repo_dir, &["init", "--quiet"])?;
    run_git(
        git_bin,
        repo_dir,
        &["config", "user.name", "tinycorgi-bench"],
    )?;
    run_git(
        git_bin,
        repo_dir,
        &["config", "user.email", "bench@tinycorgi.local"],
    )?;
    run_git(git_bin, repo_dir, &["config", "commit.gpgsign", "false"])?;
    run_git(git_bin, repo_dir, &["add", "."])?;
    run_git(
        git_bin,
        repo_dir,
        &["commit", "--quiet", "--no-verify", "-m", "init 10k probe"],
    )?;
    Ok(())
}

fn run_git(git_bin: &Path, repo_dir: &Path, args: &[&str]) -> anyhow::Result<()> {
    let status = Command::new(git_bin)
        .arg("-C")
        .arg(repo_dir)
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .status()
        .with_context(|| format!("spawn {} {:?}", git_bin.display(), args))?;
    anyhow::ensure!(
        status.success(),
        "git {:?} exited with {}",
        args,
        status.code().unwrap_or(-1)
    );
    Ok(())
}

fn resolve_git_bin() -> anyhow::Result<PathBuf> {
    for candidate in ["/usr/bin/git", "/bin/git"] {
        let path = Path::new(candidate);
        if path.is_file() {
            return Ok(path.to_path_buf());
        }
    }
    anyhow::bail!("git executable not found under /usr/bin/git or /bin/git")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_io_probe_initializes_10k_repo_and_measures_positive_latency() {
        let env = GitIoProbeEnv::create().expect("create Git+I/O probe env");
        assert_eq!(PROBE_REPO_FILE_COUNT, 10_000);
        let tick = run_single_tick(
            &env.git_bin,
            &env.repo_dir,
            &env.parse_file,
            &env.fsync_file,
        );
        assert!(tick.ok, "probe tick should succeed");
        assert!(tick.total_ms > 0.0);
        assert!(tick.git_ms >= 0.0);
        assert!(tick.io_ms >= 0.0);
    }
}
