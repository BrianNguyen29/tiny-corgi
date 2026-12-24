//! Lease queue negotiation over the daemon IPC stream.

use std::time::{Duration, Instant};

use anyhow::Context;
use tinycorgi_core::ipc::{LocalIpcStream, read_frame, send_and_recv};
use tinycorgi_protocol::{ClientMsg, DaemonMsg};
use tokio::time::timeout;

use super::{
    DAEMON_RESPONSE_TIMEOUT, GrantedLease, JobTrace, LeaseNegotiation, NegotiationError,
    QUEUE_NOTICE_TIMEOUT, QUEUE_TERMINAL_REPLY_GRACE,
};

#[allow(clippy::too_many_lines)]
pub(super) async fn wait_for_lease_grant(
    stream: &mut LocalIpcStream,
    request: &ClientMsg,
    trace: &mut Option<JobTrace>,
    queue_limit: Option<Duration>,
) -> Result<LeaseNegotiation, NegotiationError> {
    let requested_at = Instant::now();
    let mut queue_deadline = queue_limit.map(|limit| requested_at + limit);
    let first_reply = timeout(DAEMON_RESPONSE_TIMEOUT, send_and_recv(stream, request))
        .await
        .context("timed out waiting for the first lease reply")
        .and_then(|reply| reply.context("requesting a lease"))
        .map_err(NegotiationError::Unavailable)?;
    let mut reply = first_reply;
    let mut printed_wait = false;
    loop {
        match reply {
            DaemonMsg::Queued {
                position,
                reason,
                headroom_mb,
                queue_remaining_ms,
                ..
            } => {
                queue_deadline =
                    merge_queue_deadline(queue_deadline, Instant::now(), queue_remaining_ms);
                if !printed_wait {
                    eprintln!(
                        "[tinycorgi] queued at position {position} ({reason}, headroom {headroom_mb} MiB) · tinycorgi status --session"
                    );
                    printed_wait = true;
                }
                if let Some(trace) = trace.as_mut() {
                    trace.observe_queue_reason(&reason);
                }
            }
            DaemonMsg::Granted {
                lease_id,
                allocated_workers,
                reservation_mb,
                memory_high_mb,
                memory_max_mb,
                cpu_weight,
                deadline_sec,
                ..
            } => {
                if printed_wait {
                    eprintln!(
                        "[tinycorgi] granted {lease_id} after {:.1}s · {allocated_workers} workers · {reservation_mb} MiB reserved",
                        requested_at.elapsed().as_secs_f64()
                    );
                }
                if let Some(trace) = trace.as_mut() {
                    trace.mark_granted(&lease_id, allocated_workers);
                }
                return Ok(LeaseNegotiation::Granted(GrantedLease {
                    lease_id,
                    allocated_workers,
                    reservation_mb,
                    memory_high_mb,
                    memory_max_mb,
                    cpu_weight,
                    deadline_sec,
                }));
            }
            DaemonMsg::Rejected {
                reason,
                exit_code_suggestion,
                agent_hint,
                diagnosis_id,
                ..
            } => {
                return Ok(LeaseNegotiation::Rejected {
                    reason,
                    exit_code_suggestion,
                    agent_hint,
                    diagnosis_id,
                });
            }
            unexpected => {
                return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                    "unexpected lease reply: {unexpected:?}"
                )));
            }
        }
        let notice_wait = match queue_deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    if let Some(rejection) = read_terminal_rejection(stream).await {
                        return Ok(rejection);
                    }
                    return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                        "retry queue window closed before a grant"
                    )));
                }
                remaining.min(QUEUE_NOTICE_TIMEOUT)
            }
            None => QUEUE_NOTICE_TIMEOUT,
        };
        reply = match timeout(notice_wait, read_frame(stream)).await {
            Ok(result) => result
                .context("reading a queue update")
                .map_err(NegotiationError::QueueDisconnected)?,
            Err(_) if queue_deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                if let Some(rejection) = read_terminal_rejection(stream).await {
                    return Ok(rejection);
                }
                return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                    "retry queue window closed before a grant"
                )));
            }
            Err(_) => {
                return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                    "timed out waiting for a queue update"
                )));
            }
        };
    }
}

async fn read_terminal_rejection(stream: &mut LocalIpcStream) -> Option<LeaseNegotiation> {
    match timeout(QUEUE_TERMINAL_REPLY_GRACE, read_frame(stream)).await {
        Ok(Ok(DaemonMsg::Rejected {
            reason,
            exit_code_suggestion,
            agent_hint,
            diagnosis_id,
            ..
        })) => Some(LeaseNegotiation::Rejected {
            reason,
            exit_code_suggestion,
            agent_hint,
            diagnosis_id,
        }),
        _ => None,
    }
}

pub(super) fn merge_queue_deadline(
    current: Option<Instant>,
    received_at: Instant,
    remaining_ms: Option<u64>,
) -> Option<Instant> {
    let server_deadline = remaining_ms
        .and_then(|remaining| received_at.checked_add(Duration::from_millis(remaining)));
    match (current, server_deadline) {
        (Some(current), Some(server)) => Some(current.min(server)),
        (Some(current), None) => Some(current),
        (None, Some(server)) => Some(server),
        (None, None) => None,
    }
}
