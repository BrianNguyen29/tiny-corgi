//! `tinycorgi wait <job_id>`: bounded wait for a detached job, resumable while queued or running.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::Args;
use serde_json::json;

use crate::jobs::{JobStore, bounded_wait_sec};

/// Exit code returned while a job is still queued or running (`EX_TEMPFAIL`).
pub(crate) const EXIT_STILL_PENDING: i32 = 75;

/// CLI flags for `tinycorgi wait <job_id>`.
#[derive(Debug, Args)]
pub struct WaitArgs {
    /// Job identifier printed by `tinycorgi submit` or `tinycorgi exec --detached`.
    job_id: String,
    /// Seconds to wait before reporting the latest state (default 45, hard max 50).
    #[arg(long)]
    wait_sec: Option<u32>,
    /// Print the job state as JSON.
    #[arg(long)]
    json: bool,
    /// Override the detached job registry root (`$TINYCORGI_JOBS_DIR`).
    #[arg(long)]
    jobs_dir: Option<PathBuf>,
}

/// Waits up to the clamped `wait_sec` window and reports the newest job snapshot.
pub async fn execute(args: WaitArgs) -> anyhow::Result<i32> {
    let store = JobStore::resolve(args.jobs_dir.as_deref());
    let wait_sec = bounded_wait_sec(args.wait_sec);
    let state = store
        .wait(&args.job_id, Duration::from_secs(u64::from(wait_sec)))
        .await
        .with_context(|| format!("wait for job {}", args.job_id))?;
    if args.json {
        println!(
            "{}",
            serde_json::to_string(&json!({
                "job_id": state.job_id,
                "status": state.status.as_str(),
                "lease_id": state.lease_id,
                "exit_code": state.exit_code,
                "elapsed_sec": state.elapsed_sec(),
                "log_path": store.log_path(&state.job_id),
            }))?
        );
    } else {
        println!(
            "{} {} elapsed={}s log={}",
            state.job_id,
            state.status.as_str(),
            state.elapsed_sec(),
            store.log_path(&state.job_id).display()
        );
    }
    Ok(match state.status {
        status if status.is_terminal() => state.exit_code.unwrap_or(1),
        _ => EXIT_STILL_PENDING,
    })
}
