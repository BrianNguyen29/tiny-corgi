//! `tinycorgi submit -- <cmd>`: queue a detached job and return its identifier immediately.

use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use serde_json::json;
use tinycorgi_protocol::Priority;

use crate::cmd::exec_detached::{
    DetachedOrigin, DetachedRequest, describe_submission, submit_detached,
};
use crate::cmd::run::RunArgs;
use crate::jobs::JobStore;

/// CLI flags for `tinycorgi submit -- <command> [args...]`.
#[derive(Debug, Args)]
pub struct SubmitArgs {
    /// Print the submitted job as JSON.
    #[arg(long)]
    json: bool,
    /// Override the detached job registry root (`$TINYCORGI_JOBS_DIR`).
    #[arg(long)]
    jobs_dir: Option<PathBuf>,
    #[command(flatten)]
    run: RunArgs,
}

/// Starts the detached runner and prints the job identifier an agent continues from.
pub fn execute(args: SubmitArgs) -> anyhow::Result<i32> {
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
        jobs_dir: args.jobs_dir.clone(),
        origin: DetachedOrigin::CliRun,
        session: None,
    })?;
    let store = JobStore::resolve(args.jobs_dir.as_deref());
    if args.json {
        println!(
            "{}",
            serde_json::to_string(&json!({
                "job_id": state.job_id,
                "status": state.status.as_str(),
                "log_path": store.log_path(&state.job_id),
                "session_id": state.session_id,
            }))?
        );
    } else {
        println!("{}", describe_submission(&state, &store));
    }
    Ok(0)
}
