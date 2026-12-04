//! Refresh the scheduler snapshot in an interactive terminal.

use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;
use tokio::time::{MissedTickBehavior, interval};

use super::status::{snapshot, write_snapshot};

#[derive(Debug, Args)]
pub struct TopArgs {
    /// Override the daemon's local IPC endpoint.
    #[arg(long)]
    socket: Option<PathBuf>,
}

pub async fn execute(args: TopArgs) -> anyhow::Result<i32> {
    let socket = args.socket.as_deref();
    let stdout = io::stdout();
    if !stdout.is_terminal() {
        return snapshot(socket, None).await.and_then(|status| {
            write_snapshot(stdout.lock(), &status)?;
            Ok(0)
        });
    }

    let signal = tokio::signal::ctrl_c();
    tokio::pin!(signal);
    let mut ticks = interval(Duration::from_secs(1));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            signal = &mut signal => { signal?; return Ok(0); }
            _ = ticks.tick() => {}
        }
        let status = tokio::select! {
            signal = &mut signal => { signal?; return Ok(0); }
            status = snapshot(socket, None) => status?,
        };
        let mut out = stdout.lock();
        out.write_all(b"\x1b[H\x1b[2J")?;
        write_snapshot(&mut out, &status)?;
        out.flush()?;
    }
}
