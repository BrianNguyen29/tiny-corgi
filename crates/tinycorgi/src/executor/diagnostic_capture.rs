use std::collections::VecDeque;
use std::io::IsTerminal;
use std::time::{Duration, Instant};

use tinycorgi_core::adapters::RunnerKind;
use tinycorgi_core::diagnostics::{MAX_LOG_TAIL_BYTES, redact_secrets};
use tinycorgi_core::platform::{ContainedChild, StdioPolicy};
use tinycorgi_protocol::{ContainmentHandle, DeadlineCpuWindow, HostConfig};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::JoinHandle;

pub(super) fn stdio(config: &HostConfig, runner: RunnerKind) -> StdioPolicy {
    if !config.policy.capture_logs
        || config.policy.max_log_bytes_per_job == 0
        || std::io::stderr().is_terminal()
    {
        return StdioPolicy::Inherit;
    }
    if runner == RunnerKind::Pytest && !std::io::stdout().is_terminal() {
        return StdioPolicy::CaptureOutput;
    }
    StdioPolicy::CaptureStderr
}

pub(super) struct DiagnosticTails {
    pub stderr: String,
    pub stdout: String,
}

pub(super) struct DiagnosticCapture {
    stderr: Option<JoinHandle<String>>,
    stdout: Option<JoinHandle<String>>,
}

impl DiagnosticCapture {
    pub(super) fn start(child: &mut ContainedChild, limit: usize) -> Self {
        let limit = limit.min(MAX_LOG_TAIL_BYTES);
        let stdout = child.take_stdout();
        let stderr_limit = if stdout.is_some() {
            limit.div_ceil(2)
        } else {
            limit
        };
        Self {
            stderr: child
                .take_stderr()
                .map(|stderr| tokio::spawn(tee_output(stderr, tokio::io::stderr(), stderr_limit))),
            stdout: stdout.map(|stdout| {
                tokio::spawn(tee_output(
                    stdout,
                    tokio::io::stdout(),
                    limit - stderr_limit,
                ))
            }),
        }
    }

    pub(super) async fn finish(mut self, cleanup_confirmed: bool) -> DiagnosticTails {
        // A surviving process or inherited writer can hold a pipe open after root exit.
        let wait = Duration::from_millis(if cleanup_confirmed { 2_000 } else { 500 });
        let (stderr, stdout) = tokio::join!(
            finish_tail(self.stderr.as_mut(), wait),
            finish_tail(self.stdout.as_mut(), wait)
        );
        DiagnosticTails { stderr, stdout }
    }
}

async fn finish_tail(task: Option<&mut JoinHandle<String>>, wait: Duration) -> String {
    let Some(task) = task else {
        return String::new();
    };
    tokio::time::timeout(wait, task)
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
}

impl Drop for DiagnosticCapture {
    fn drop(&mut self) {
        for task in [&self.stderr, &self.stdout].into_iter().flatten() {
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

async fn tee_output(
    mut source: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
    limit: usize,
) -> String {
    let mut output = Some(output);
    let mut chunk = [0; 8192];
    let mut tail = VecDeque::with_capacity(limit);
    let mut truncated = false;
    while let Ok(n) = source.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        for &byte in chunk[..n].iter().filter(|_| limit > 0) {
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
    let redacted = redact_secrets(&String::from_utf8_lossy(whole_lines));
    if redacted.len() <= limit {
        redacted
    } else {
        let start = redacted.ceil_char_boundary(redacted.len() - limit);
        redacted[start..]
            .split_once('\n')
            .map_or_else(String::new, |(_, rest)| rest.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::{DiagnosticCapture, tee_output};
    use std::time::Duration;

    #[tokio::test]
    async fn unfinished_drain_preserves_the_other_streams_tail() {
        let (_writer, reader) = tokio::io::duplex(64);
        let capture = DiagnosticCapture {
            stderr: Some(tokio::spawn(tee_output(reader, tokio::io::sink(), 64))),
            stdout: Some(tokio::spawn(async { String::from("completed stdout") })),
        };
        let tails = tokio::time::timeout(Duration::from_secs(4), capture.finish(true))
            .await
            .expect("open writer cannot keep a completed job alive indefinitely");
        assert_eq!(tails.stderr, "");
        assert_eq!(tails.stdout, "completed stdout");
    }
}
