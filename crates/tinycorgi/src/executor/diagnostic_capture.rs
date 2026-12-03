use std::collections::VecDeque;
use std::io::IsTerminal;
use std::time::Duration;

use tinycorgi_core::diagnostics::{MAX_LOG_TAIL_BYTES, redact_secrets};
use tinycorgi_core::platform::{ContainedChild, StdioPolicy};
use tinycorgi_protocol::HostConfig;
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
