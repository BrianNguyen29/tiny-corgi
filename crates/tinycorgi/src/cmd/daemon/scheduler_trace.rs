//! Opt-in benchmark trace writer, decoupled from scheduler admission.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use tinycorgi_core::scheduler::{ScheduleDecision, SchedulerState, decide};
use tinycorgi_core::scheduler_trace::{SCHEMA_VERSION, TraceHeader, TraceRecord, TraceStep};
use tinycorgi_protocol::HostConfig;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const BUFFER_STEPS: usize = 64;
const MAX_STEPS: usize = 10_000;

pub(super) struct SchedulerTrace {
    sender: mpsc::Sender<TraceRecord>,
    writer: JoinHandle<anyhow::Result<()>>,
    steps: usize,
    truncated: bool,
}

impl SchedulerTrace {
    pub(super) fn start(path: Option<&Path>, cfg: &HostConfig) -> anyhow::Result<Option<Self>> {
        let Some(path) = path else { return Ok(None) };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(path)
            .with_context(|| format!("create trace {}", path.display()))?;
        let header = TraceHeader {
            schema_version: SCHEMA_VERSION,
            config: cfg.clone(),
        };
        let (sender, receiver) = mpsc::channel(BUFFER_STEPS);
        let writer = tokio::task::spawn_blocking(move || write_trace(file, header, receiver));
        Ok(Some(Self {
            sender,
            writer,
            steps: 0,
            truncated: false,
        }))
    }

    pub(super) fn decide(
        &mut self,
        state: &mut SchedulerState,
        cfg: &HostConfig,
        now: Duration,
    ) -> Vec<ScheduleDecision> {
        if !self.truncated && !state.session_queues.is_empty() {
            if self.steps < MAX_STEPS
                && let Ok(permit) = self.sender.try_reserve()
            {
                let before = state.clone();
                let decisions = decide(state, cfg, now);
                permit.send(TraceRecord::Step(Box::new(TraceStep {
                    now,
                    state: before,
                    decisions: decisions.clone(),
                })));
                self.steps += 1;
                return decisions;
            }
            tracing::warn!(
                steps = self.steps,
                "scheduler trace stopped before completion (writer unavailable or trace limit reached)"
            );
            self.truncated = true;
        }
        decide(state, cfg, now)
    }

    pub(super) async fn finish(self) {
        let footer = if self.truncated {
            TraceRecord::Truncated { steps: self.steps }
        } else {
            TraceRecord::End { steps: self.steps }
        };
        let _ = self.sender.send(footer).await;
        drop(self.sender);
        match self.writer.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "failed writing scheduler trace"),
            Err(error) => tracing::warn!(%error, "scheduler trace writer stopped"),
        }
    }
}

fn write_trace(
    file: File,
    header: TraceHeader,
    mut receiver: mpsc::Receiver<TraceRecord>,
) -> anyhow::Result<()> {
    let mut writer = BufWriter::new(file);
    write_record(&mut writer, &TraceRecord::Header(Box::new(header)))?;
    while let Some(record) = receiver.blocking_recv() {
        write_record(&mut writer, &record)?;
    }
    writer.flush()?;
    Ok(())
}

fn write_record(writer: &mut impl Write, record: &TraceRecord) -> anyhow::Result<()> {
    serde_json::to_writer(&mut *writer, record)?;
    writer.write_all(b"\n")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn recorder_requires_new_file_and_flushes_footer() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("scheduler.jsonl");
        let cfg = HostConfig::default();
        let trace = SchedulerTrace::start(Some(&path), &cfg)?.context("enabled trace")?;
        assert!(SchedulerTrace::start(Some(&path), &cfg).is_err());
        trace.finish().await;
        let json = std::fs::read_to_string(&path)?;
        let records = json
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<Vec<TraceRecord>, _>>()?;
        assert!(matches!(
            records.as_slice(),
            [TraceRecord::Header(_), TraceRecord::End { steps: 0 }]
        ));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(path)?.permissions().mode() & 0o077, 0);
        }
        Ok(())
    }
}
