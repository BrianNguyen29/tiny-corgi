//! SQLite history and diagnosis persistence for the daemon.

use std::collections::{HashMap, VecDeque};
use std::path::Path;

use tinycorgi_core::estimator::HistoricalRunSample;
use tinycorgi_core::store::{DEFAULT_MAX_SAMPLES_PER_FINGERPRINT, HistoryStore, RecordedRun};
use tinycorgi_protocol::{DaemonMsg, DiagnosisPayload, Fingerprint};
use tokio::sync::{mpsc, oneshot};

use super::unix_timestamp_secs;

const COMPACT_EVERY_N_RUNS: u64 = 50;

#[derive(Default)]
pub(super) struct StoreInit {
    pub(super) initial_history: HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    pub(super) tx: Option<std::sync::mpsc::Sender<PersistTask>>,
    pub(super) worker: Option<std::thread::JoinHandle<()>>,
}

pub(super) struct PersistTask {
    pub(super) diagnosis: DiagnosisPayload,
    pub(super) recorded_at_unix_s: i64,
    pub(super) completion: PersistCompletion,
}

pub(super) enum PersistCompletion {
    Run {
        retry_candidate: bool,
        peak_mb: u64,
        verified_tree: Option<String>,
        reply: oneshot::Sender<DaemonMsg>,
    },
    Admission {
        budget: Option<tinycorgi_protocol::AdmissionBudget>,
        reply: mpsc::Sender<DaemonMsg>,
        reason: String,
        agent_hint: String,
    },
}

impl PersistTask {
    pub(super) fn complete(self, persisted: bool) {
        match self.completion {
            PersistCompletion::Run {
                retry_candidate,
                reply,
                ..
            } => {
                let _ = reply.send(DaemonMsg::DiagnosisResult {
                    diagnosis: Box::new(self.diagnosis),
                    retry_allowed: retry_candidate && persisted,
                });
            }
            PersistCompletion::Admission {
                budget,
                reply,
                reason,
                agent_hint,
            } => {
                let _ = reply.try_send(DaemonMsg::Rejected {
                    reason,
                    budget,
                    exit_code_suggestion: if budget.is_some() { 78 } else { 75 },
                    agent_hint,
                    diagnosis_id: persisted.then_some(self.diagnosis.job_id),
                });
            }
        }
    }
}

pub(super) fn init_store_and_worker(db_path: &Path, retention_days: u32) -> StoreInit {
    let store = match HistoryStore::open_or_recover(db_path) {
        Ok(outcome) => {
            if let Some(q_path) = outcome.quarantined_path {
                tracing::warn!(
                    db = %db_path.display(),
                    quarantined = %q_path.display(),
                    "recovered corrupt history DB without blocking daemon startup"
                );
            }
            outcome.store
        }
        Err(err) => {
            tracing::warn!(
                db = %db_path.display(),
                error = %err,
                "failed opening SQLite store; continuing with in-memory history only"
            );
            return StoreInit::default();
        }
    };

    let initial_history = store
        .load_all_recent_samples(DEFAULT_MAX_SAMPLES_PER_FINGERPRINT)
        .unwrap_or_else(|err| {
            tracing::warn!(error = %err, "failed preloading historical samples");
            HashMap::new()
        });

    let (tx, rx) = std::sync::mpsc::channel::<PersistTask>();
    let worker = std::thread::Builder::new()
        .name("tc-sqlite-wal".to_string())
        .spawn(move || run_store_worker(store, &rx, retention_days))
        .ok();

    if worker.is_none() {
        return StoreInit {
            initial_history,
            tx: None,
            worker: None,
        };
    }

    StoreInit {
        initial_history,
        tx: Some(tx),
        worker,
    }
}

fn run_store_worker(
    mut store: HistoryStore,
    rx: &std::sync::mpsc::Receiver<PersistTask>,
    retention_days: u32,
) {
    if let Err(err) = store.compact(
        DEFAULT_MAX_SAMPLES_PER_FINGERPRINT,
        retention_days,
        unix_timestamp_secs(),
    ) {
        tracing::warn!(error = %err, "startup SQLite compaction failed cleanly");
    }

    let mut persisted_count = 0u64;
    while let Ok(mut task) = rx.recv() {
        let diagnosis = &task.diagnosis;
        let started = std::time::Instant::now();
        let persisted = match &task.completion {
            PersistCompletion::Run {
                peak_mb,
                verified_tree,
                ..
            } => store.record_run_with_tree(
                &RecordedRun {
                    lease_id: diagnosis.job_id.as_str(),
                    fingerprint: &diagnosis.fingerprint,
                    session_id: diagnosis.session_id.as_str(),
                    allocated_workers: diagnosis.execution.allocated_workers,
                    peak_mb: *peak_mb,
                    duration_ms: diagnosis.execution.duration_ms,
                    outcome_class: diagnosis.classification,
                    diagnosis: Some(diagnosis),
                    recorded_at_unix_s: task.recorded_at_unix_s,
                },
                verified_tree.as_deref(),
            ),
            PersistCompletion::Admission { .. } => store
                .record_admission_diagnosis(diagnosis, task.recorded_at_unix_s)
                .map(|()| false),
        };
        tracing::debug!(job = %diagnosis.job_id, sqlite_us = started.elapsed().as_micros(),
            success = persisted.is_ok(), "SQLite history write");
        if let Err(ref err) = persisted {
            tracing::warn!(job = %diagnosis.job_id, error = %err, "failed persisting diagnosis to SQLite");
        } else {
            persisted_count = persisted_count.saturating_add(1);
            if persisted_count.is_multiple_of(COMPACT_EVERY_N_RUNS) {
                let _ = store.compact(
                    DEFAULT_MAX_SAMPLES_PER_FINGERPRINT,
                    retention_days,
                    task.recorded_at_unix_s,
                );
            }
        }
        task.diagnosis.flaky_candidate = matches!(persisted, Ok(true));
        task.complete(persisted.is_ok());
    }
}
