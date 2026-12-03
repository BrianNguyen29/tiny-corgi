use std::collections::VecDeque;
use std::io::IsTerminal;
use std::time::{Duration, Instant};

use tinycorgi_core::diagnostics::{MAX_LOG_TAIL_BYTES, redact_secrets};
use tinycorgi_core::platform::{ContainedChild, StdioPolicy};
use tinycorgi_protocol::{ContainmentHandle, DeadlineCpuWindow, HostConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::ChildStderr;
use tokio::task::JoinHandle;

pub(super) fn stdio(config: &HostConfig) -> StdioPolicy {
    if config.policy.capture_logs
        && config.policy.max_log_bytes_per_job > 0
        && !std::io::stderr().is_terminal()
    {
        StdioPolicy::CaptureStderr
    } else {
        StdioPolicy::Inherit
    }
}

pub(super) struct DiagnosticCapture(Option<JoinHandle<String>>);

impl DiagnosticCapture {
    pub(super) fn start(child: &mut ContainedChild, limit: usize) -> Self {
        Self(
            child
                .take_stderr()
                .map(|stderr| tokio::spawn(tee_stderr(stderr, limit.min(MAX_LOG_TAIL_BYTES)))),
        )
    }

    pub(super) async fn finish(mut self) -> String {
        let Some(task) = self.0.as_mut() else {
            return String::new();
        };
        tokio::time::timeout(Duration::from_millis(500), task)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
    }
}

impl Drop for DiagnosticCapture {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

pub(super) struct CpuSample {
    started: Instant,
    finished: Instant,
    usage_us: u64,
    stall_us: Option<u64>,
}

impl CpuSample {
    pub(super) fn window_ready(&self) -> bool {
        self.finished.elapsed() >= Duration::from_millis(500)
    }

    pub(super) async fn read(
        handle: &ContainmentHandle,
        win32_sample: Option<(Instant, u64)>,
    ) -> Option<Self> {
        if matches!(handle, ContainmentHandle::Win32Job { .. }) {
            let (at, usage_us) = win32_sample?;
            return (at.elapsed() <= Duration::from_millis(500)).then_some(Self {
                started: at,
                finished: at,
                usage_us,
                stall_us: None,
            });
        }
        let ContainmentHandle::SystemdScope { cgroup_path, .. } = handle else {
            return None;
        };
        let path = std::path::Path::new(cgroup_path);
        let started = Instant::now();
        let usage = tokio::fs::read_to_string(path.join("cpu.stat"))
            .await
            .ok()?;
        let usage_us = usage
            .lines()
            .find_map(|line| line.strip_prefix("usage_usec "))?
            .parse()
            .ok()?;
        let stall_us = tokio::fs::read_to_string(path.join("cpu.pressure"))
            .await
            .ok()
            .and_then(|raw| {
                raw.lines()
                    .find_map(|line| line.strip_prefix("some "))?
                    .split_whitespace()
                    .find_map(|field| field.strip_prefix("total="))?
                    .parse()
                    .ok()
            });
        Some(Self {
            started,
            finished: Instant::now(),
            usage_us,
            stall_us,
        })
    }

    pub(super) fn window_since(&self, first: &Self) -> Option<DeadlineCpuWindow> {
        // Bracket both reads since the kernel takes its snapshots inside the filesystem calls.
        let elapsed_us = u64::try_from(
            self.finished
                .checked_duration_since(first.started)?
                .as_micros(),
        )
        .ok()?;
        if !(500_000..=10_000_000).contains(&elapsed_us) {
            return None;
        }
        let stall_us = self
            .stall_us
            .zip(first.stall_us)
            .and_then(|(last, first)| last.checked_sub(first));
        Some(DeadlineCpuWindow {
            elapsed_us,
            usage_us: self.usage_us.checked_sub(first.usage_us)?,
            stall_us,
        })
    }
}

async fn tee_stderr(mut source: ChildStderr, limit: usize) -> String {
    let mut output = Some(tokio::io::stderr());
    let mut chunk = [0; 8192];
    let mut tail = VecDeque::with_capacity(limit);
    let mut truncated = false;
    while let Ok(n) = source.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        for &byte in &chunk[..n] {
            if tail.len() == limit {
                tail.pop_front();
                truncated = true;
            }
            tail.push_back(byte);
        }
        if let Some(sink) = output.as_mut()
            && sink.write_all(&chunk[..n]).await.is_err()
        {
            output = None;
        }
    }
    if let Some(mut sink) = output {
        let _ = sink.flush().await;
    }
    let raw = tail.make_contiguous();
    let whole_lines = if truncated {
        raw.iter()
            .position(|byte| *byte == b'\n')
            .map_or(&[][..], |newline| &raw[newline + 1..])
    } else {
        raw
    };
    redact_secrets(&String::from_utf8_lossy(whole_lines))
}
