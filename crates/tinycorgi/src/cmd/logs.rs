//! Read a detached job's bounded output log.

use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;

use crate::jobs::{JobStore, bounded_tail_lines};

#[derive(Debug, Args)]
pub struct LogsArgs {
    /// Detached job identifier from `exec --detached`, `submit` or MCP.
    job_id: String,
    /// Maximum number of lines to show from the end of the log.
    #[arg(long)]
    tail: Option<u32>,
    /// Wait for new output until the job finishes or Ctrl+C is pressed.
    #[arg(long)]
    follow: bool,
    /// Override the detached job registry path.
    #[arg(long)]
    jobs_dir: Option<PathBuf>,
}

pub async fn execute(args: LogsArgs) -> anyhow::Result<i32> {
    let store = JobStore::resolve(args.jobs_dir.as_deref());
    let line_count = bounded_tail_lines(args.tail);
    let signal = tokio::signal::ctrl_c();
    tokio::pin!(signal);
    let mut previous = String::new();
    loop {
        let state = store.load(&args.job_id)?;
        let next = store.tail_log(&args.job_id, line_count)?;
        print_new_tail(&previous, &next)?;
        if !args.follow || state.status.is_terminal() {
            return Ok(0);
        }
        previous = next;
        tokio::select! {
            result = &mut signal => { result?; return Ok(0); }
            () = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
    }
}

fn print_new_tail(previous: &str, next: &str) -> io::Result<()> {
    // After rotation or movement of the bounded window, keep the shared suffix once.
    let shared = previous
        .split_inclusive('\n')
        .scan(0, |offset, line| {
            let start = *offset;
            *offset += line.len();
            Some(&previous[start..])
        })
        .find(|suffix| next.starts_with(suffix))
        .map_or(0, str::len);
    let mut stdout = io::stdout().lock();
    stdout.write_all(&next.as_bytes()[shared..])?;
    stdout.flush()
}
