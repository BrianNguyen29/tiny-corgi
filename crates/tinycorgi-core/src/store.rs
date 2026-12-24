//! Persistent SQLite WAL store for run history and evidence diagnostics (`ADR-004`).
//!
//! Features:
//! - WAL mode (`synchronous = NORMAL`, `busy_timeout = 3000`) for fast concurrent reads/writes.
//! - Self-healing corruption recovery: corrupt or unreadable DBs are moved to `.corrupt.<ts>` and
//!   recreated cleanly without blocking execution.
//! - Bounded retention compaction: enforces at most [`DEFAULT_MAX_SAMPLES_PER_FINGERPRINT`] (`100`)
//!   samples per fingerprint plus `log_retention_days` expiry.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use thiserror::Error;
use tinycorgi_protocol::{
    DiagnosisPayload, Fingerprint, ObservationContext, ObservationStatus, OutcomeClass,
};

use crate::estimator::HistoricalRunSample;

/// Maximum persisted run history samples kept per command [`Fingerprint`].
pub const DEFAULT_MAX_SAMPLES_PER_FINGERPRINT: usize = 100;

/// Schema version stored inside `schema_meta`.
const STORE_SCHEMA_VERSION: &str = "1";

const SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS run_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lease_id TEXT NOT NULL,
    fingerprint_key TEXT NOT NULL,
    repo_id TEXT NOT NULL,
    runner TEXT NOT NULL,
    subcommand TEXT NOT NULL,
    normalized_target TEXT NOT NULL,
    session_id TEXT NOT NULL,
    allocated_workers INTEGER NOT NULL,
    peak_mb INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    outcome_class TEXT NOT NULL,
    toolchain TEXT,
    profile TEXT,
    cache_mode TEXT,
    worker_cap INTEGER,
    observation_status TEXT,
    recorded_at_unix_s INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_history_fp_id
    ON run_history (fingerprint_key, id DESC);
CREATE INDEX IF NOT EXISTS idx_run_history_ts
    ON run_history (recorded_at_unix_s);

CREATE TABLE IF NOT EXISTS run_git_tree (
    run_id INTEGER PRIMARY KEY REFERENCES run_history(id) ON DELETE CASCADE,
    tree_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS job_diagnostics (
    job_id TEXT PRIMARY KEY,
    fingerprint_key TEXT NOT NULL,
    session_id TEXT NOT NULL,
    outcome_class TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    recorded_at_unix_s INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_job_diagnostics_ts
    ON job_diagnostics (recorded_at_unix_s DESC);
";

/// Errors returned by SQLite persistence operations.
#[derive(Debug, Error)]
pub enum StoreError {
    /// Failed preparing data directory or file permissions.
    #[error("store I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// SQLite engine error.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// Corrupt database failed post-quarantine recreation or `quick_check`.
    #[error("database integrity check failed: {0}")]
    Corrupt(String),
    /// JSON serialization/deserialization failed for [`DiagnosisPayload`].
    #[error("diagnostics JSON codec error: {0}")]
    Json(#[from] serde_json::Error),
    /// Additive schema migration failed without evidence of database corruption.
    #[error("schema migration error: {0}")]
    Migration(String),
}

/// Summary of opening or recovering the SQLite history store.
#[derive(Debug)]
pub struct StoreOpenOutcome {
    /// Live SQLite WAL store handle.
    pub store: HistoryStore,
    /// `true` if a corrupt existing DB file was quarantined to `.corrupt.<ts>` during open.
    pub recovered_from_corrupt: bool,
    /// Quarantine path when recovery occurred.
    pub quarantined_path: Option<PathBuf>,
}

/// Parameters for persisting one finished workload run and its optional diagnosis.
#[derive(Debug, Clone)]
pub struct RecordedRun<'a> {
    /// Unique lease identifier (`job_id`).
    pub lease_id: &'a str,
    /// Canonical workload fingerprint.
    pub fingerprint: &'a Fingerprint,
    /// Originating session identifier.
    pub session_id: &'a str,
    /// Worker count used when peak memory was measured.
    pub allocated_workers: u32,
    /// Peak RSS / commit MB observed (`0` if unavailable; only positive samples feed estimator).
    pub peak_mb: u64,
    /// Total duration in milliseconds.
    pub duration_ms: u64,
    /// Normalized diagnostic classification.
    pub outcome_class: OutcomeClass,
    /// Optional serialized diagnosis payload persisted for `tinycorgi explain`.
    pub diagnosis: Option<&'a DiagnosisPayload>,
    /// Unix timestamp in seconds when recorded.
    pub recorded_at_unix_s: i64,
}

/// Optional bounded estimator context and cap exposure for one recorded run.
#[derive(Debug, Clone)]
pub struct RecordedObservation<'a> {
    /// Bounded labels; invalid tokens are dropped before persistence.
    pub context: &'a ObservationContext,
    /// `true` when a memory cap or throttle may have censored the observed peak.
    pub memory_capped: bool,
}

/// Summary returned after running retention and sample-cap compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CompactionStats {
    /// Rows pruned because per-fingerprint count exceeded the cap.
    pub pruned_excess_samples: usize,
    /// Run history rows pruned because age exceeded `retention_days`.
    pub pruned_expired_runs: usize,
    /// Diagnostics rows pruned because age exceeded `retention_days`.
    pub pruned_expired_diagnostics: usize,
}

/// Persistent SQLite WAL history and diagnostics store.
#[derive(Debug)]
pub struct HistoryStore {
    path: PathBuf,
    conn: Connection,
}

mod stats;
pub use stats::{Efficiency, RunStats, WorkerStats};

impl HistoryStore {
    /// Resolves the default user-scoped SQLite database path (`$TINYCORGI_DB` or state dir).
    #[must_use]
    pub fn default_db_path() -> PathBuf {
        if let Ok(raw) = std::env::var("TINYCORGI_DB")
            && !raw.trim().is_empty()
        {
            return PathBuf::from(raw);
        }
        #[cfg(windows)]
        if let Ok(local_app_data) = std::env::var("LOCALAPPDATA")
            && !local_app_data.trim().is_empty()
        {
            return PathBuf::from(local_app_data)
                .join("tinycorgi")
                .join("state.db");
        }
        if let Ok(xdg_state) = std::env::var("XDG_STATE_HOME")
            && !xdg_state.trim().is_empty()
        {
            return PathBuf::from(xdg_state).join("tinycorgi").join("state.db");
        }
        if let Ok(home) = std::env::var("HOME")
            && !home.trim().is_empty()
        {
            return PathBuf::from(home).join(".tinycorgi").join("state.db");
        }
        std::env::temp_dir().join("tinycorgi-state.db")
    }

    /// Opens the SQLite WAL store at `path`, automatically quarantining corrupt files (`ADR-004`).
    pub fn open_or_recover(path: &Path) -> Result<StoreOpenOutcome, StoreError> {
        ensure_private_parent_dir(path)?;

        match open_verified_connection(path) {
            Ok(conn) => {
                restrict_db_permissions(path);
                Ok(StoreOpenOutcome {
                    store: Self {
                        path: path.to_path_buf(),
                        conn,
                    },
                    recovered_from_corrupt: false,
                    quarantined_path: None,
                })
            }
            Err(first_err) if path.exists() && is_corruption_error(&first_err) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %first_err,
                    "SQLite history store corrupted or unreadable; quarantining and recreating clean DB"
                );
                let quarantined = quarantine_corrupt_db(path)?;
                let conn = open_verified_connection(path)?;
                restrict_db_permissions(path);
                Ok(StoreOpenOutcome {
                    store: Self {
                        path: path.to_path_buf(),
                        conn,
                    },
                    recovered_from_corrupt: true,
                    quarantined_path: Some(quarantined),
                })
            }
            Err(err) => Err(err),
        }
    }

    /// Opens existing history for diagnostic queries without creating or recovering the database.
    pub fn open_read_only(path: &Path) -> Result<Self, StoreError> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(std::time::Duration::from_secs(3))?;
        Ok(Self {
            path: path.to_path_buf(),
            conn,
        })
    }

    /// Returns the path backing this store.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Records a finished run (and optional diagnosis) in one WAL transaction.
    pub fn record_run(&mut self, run: &RecordedRun<'_>) -> Result<(), StoreError> {
        self.record_run_inner(run, None, None).map(|_| ())
    }

    /// Records a finished run together with bounded estimator context and cap exposure.
    pub fn record_run_with_observation(
        &mut self,
        run: &RecordedRun<'_>,
        observation: &RecordedObservation<'_>,
    ) -> Result<(), StoreError> {
        self.record_run_inner(run, None, Some(observation))
            .map(|_| ())
    }

    /// Records a run with a client-verified clean Git tree and returns whether it
    /// passed after a test failure in that same fingerprint, worker count, and tree.
    pub fn record_run_with_tree(
        &mut self,
        run: &RecordedRun<'_>,
        verified_tree: Option<&str>,
    ) -> Result<bool, StoreError> {
        self.record_run_inner(run, verified_tree, None)
    }

    /// Records a run with a verified tree and bounded estimator context metadata.
    pub fn record_run_with_tree_and_observation(
        &mut self,
        run: &RecordedRun<'_>,
        observation: &RecordedObservation<'_>,
        verified_tree: Option<&str>,
    ) -> Result<bool, StoreError> {
        self.record_run_inner(run, verified_tree, Some(observation))
    }

    fn record_run_inner(
        &mut self,
        run: &RecordedRun<'_>,
        verified_tree: Option<&str>,
        observation: Option<&RecordedObservation<'_>>,
    ) -> Result<bool, StoreError> {
        let fp_key = fingerprint_storage_key(run.fingerprint);
        let workers = i64::from(run.allocated_workers.max(1));
        let peak_mb = i64::try_from(run.peak_mb).unwrap_or(i64::MAX);
        let duration_ms = i64::try_from(run.duration_ms).unwrap_or(i64::MAX);
        let outcome = run.outcome_class.as_str();
        let mut context = observation
            .map(|item| item.context.clone())
            .unwrap_or_default();
        context.sanitize();
        let memory_capped = observation.is_some_and(|item| item.memory_capped);
        let observation_status =
            ObservationStatus::from_outcome(run.outcome_class, run.peak_mb, memory_capped);
        let worker_cap = context.worker_cap.map(i64::from);

        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let flaky_candidate = run.outcome_class == OutcomeClass::Passed
            && match verified_tree {
                Some(tree) => {
                    previous_outcome_for_tree(&tx, &fp_key, workers, tree)?.as_deref()
                        == Some(OutcomeClass::TestFailure.as_str())
                }
                None => false,
            };
        tx.execute(
            "INSERT INTO run_history (
                lease_id, fingerprint_key, repo_id, runner, subcommand, normalized_target,
                session_id, allocated_workers, peak_mb, duration_ms, outcome_class,
                toolchain, profile, cache_mode, worker_cap, observation_status,
                recorded_at_unix_s
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            params![
                run.lease_id,
                &fp_key,
                &run.fingerprint.repo_id,
                &run.fingerprint.runner,
                &run.fingerprint.subcommand,
                &run.fingerprint.normalized_target,
                run.session_id,
                workers,
                peak_mb,
                duration_ms,
                outcome,
                context.toolchain.as_deref(),
                context.profile.as_deref(),
                context.cache_mode.as_deref(),
                worker_cap,
                observation_status.as_str(),
                run.recorded_at_unix_s,
            ],
        )?;

        if let Some(tree) = verified_tree {
            tx.execute(
                "INSERT INTO run_git_tree (run_id, tree_hash) VALUES (?1, ?2)",
                params![tx.last_insert_rowid(), tree],
            )?;
        }
        if let Some(diag) = run.diagnosis {
            let mut flagged;
            let diagnosis = if flaky_candidate {
                flagged = diag.clone();
                flagged.flaky_candidate = true;
                &flagged
            } else {
                diag
            };
            write_diagnosis(&tx, diagnosis, &fp_key, outcome, run.recorded_at_unix_s)?;
        }

        tx.commit()?;
        Ok(flaky_candidate)
    }

    /// Saves a diagnostic for a request that did not acquire a lease.
    pub fn record_admission_diagnosis(
        &self,
        diagnosis: &DiagnosisPayload,
        recorded_at_unix_s: i64,
    ) -> Result<(), StoreError> {
        write_diagnosis(
            &self.conn,
            diagnosis,
            &fingerprint_storage_key(&diagnosis.fingerprint),
            diagnosis.classification.as_str(),
            recorded_at_unix_s,
        )
    }

    /// Loads the most recent uncensored positive-peak samples in oldest-to-newest order.
    ///
    /// Older rows without observation metadata remain eligible when they are `Passed` with a
    /// positive peak, preserving the historic loader contract. Censored rows are excluded.
    pub fn load_samples_for_fingerprint(
        &self,
        fingerprint: &Fingerprint,
        limit: usize,
    ) -> Result<Vec<HistoricalRunSample>, StoreError> {
        let fp_key = fingerprint_storage_key(fingerprint);
        let limit_i64 = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        let extended = self.has_extended_history_columns()?;
        let mut rev = Vec::new();
        if extended {
            let mut stmt = self.conn.prepare(
                "SELECT allocated_workers, peak_mb, outcome_class, toolchain, profile, cache_mode,
                        worker_cap, observation_status
                 FROM run_history
                 WHERE fingerprint_key = ?1 AND peak_mb > 0 AND outcome_class = ?3
                   AND (observation_status IS NULL OR observation_status = ?4)
                 ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(
                params![
                    fp_key,
                    limit_i64,
                    OutcomeClass::Passed.as_str(),
                    ObservationStatus::Success.as_str()
                ],
                |row| extended_sample_from_row(row, 0),
            )?;
            for item in rows {
                rev.push(item?);
            }
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT allocated_workers, peak_mb, outcome_class FROM run_history
                 WHERE fingerprint_key = ?1 AND peak_mb > 0 AND outcome_class = ?3
                 ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(
                params![fp_key, limit_i64, OutcomeClass::Passed.as_str()],
                |row| legacy_sample_from_row(row, 0),
            )?;
            for item in rows {
                rev.push(item?);
            }
        }
        rev.reverse();
        Ok(rev)
    }

    /// Loads every recent observation for a fingerprint, including censored and missing peaks.
    ///
    /// Callers that train calibration must filter with
    /// [`HistoricalRunSample::is_calibratable`].
    pub fn load_observations_for_fingerprint(
        &self,
        fingerprint: &Fingerprint,
        limit: usize,
    ) -> Result<Vec<HistoricalRunSample>, StoreError> {
        let fp_key = fingerprint_storage_key(fingerprint);
        let limit_i64 = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        let extended = self.has_extended_history_columns()?;
        let mut rev = Vec::new();
        if extended {
            let mut stmt = self.conn.prepare(
                "SELECT allocated_workers, peak_mb, outcome_class, toolchain, profile, cache_mode,
                        worker_cap, observation_status
                 FROM run_history
                 WHERE fingerprint_key = ?1
                 ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![fp_key, limit_i64], |row| {
                extended_sample_from_row(row, 0)
            })?;
            for item in rows {
                rev.push(item?);
            }
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT allocated_workers, peak_mb, outcome_class FROM run_history
                 WHERE fingerprint_key = ?1
                 ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![fp_key, limit_i64], |row| {
                legacy_sample_from_row(row, 0)
            })?;
            for item in rows {
                rev.push(item?);
            }
        }
        rev.reverse();
        Ok(rev)
    }

    /// Preloads recent uncensored positive-peak samples grouped by [`Fingerprint`].
    pub fn load_all_recent_samples(
        &self,
        per_fp_cap: usize,
    ) -> Result<HashMap<Fingerprint, VecDeque<HistoricalRunSample>>, StoreError> {
        let cap = per_fp_cap.max(1);
        let extended = self.has_extended_history_columns()?;
        let mut grouped: HashMap<Fingerprint, VecDeque<HistoricalRunSample>> = HashMap::new();
        if extended {
            let mut stmt = self.conn.prepare(
                "SELECT repo_id, runner, subcommand, normalized_target, allocated_workers, peak_mb,
                        outcome_class, toolchain, profile, cache_mode, worker_cap,
                        observation_status
                 FROM run_history
                 WHERE peak_mb > 0 AND outcome_class = ?1
                   AND (observation_status IS NULL OR observation_status = ?2)
                 ORDER BY id ASC",
            )?;
            let rows = stmt.query_map(
                [
                    OutcomeClass::Passed.as_str(),
                    ObservationStatus::Success.as_str(),
                ],
                |row| {
                    let fp = Fingerprint {
                        repo_id: row.get(0)?,
                        runner: row.get(1)?,
                        subcommand: row.get(2)?,
                        normalized_target: row.get(3)?,
                    };
                    Ok((fp, extended_sample_from_row(row, 4)?))
                },
            )?;
            for row in rows {
                let (fp, sample) = row?;
                if !sample.is_calibratable() {
                    continue;
                }
                let ring = grouped.entry(fp).or_default();
                if ring.len() >= cap {
                    ring.pop_front();
                }
                ring.push_back(sample);
            }
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT repo_id, runner, subcommand, normalized_target, allocated_workers, peak_mb,
                        outcome_class
                 FROM run_history
                 WHERE peak_mb > 0 AND outcome_class = ?1
                 ORDER BY id ASC",
            )?;
            let rows = stmt.query_map([OutcomeClass::Passed.as_str()], |row| {
                let fp = Fingerprint {
                    repo_id: row.get(0)?,
                    runner: row.get(1)?,
                    subcommand: row.get(2)?,
                    normalized_target: row.get(3)?,
                };
                Ok((fp, legacy_sample_from_row(row, 4)?))
            })?;
            for row in rows {
                let (fp, sample) = row?;
                let ring = grouped.entry(fp).or_default();
                if ring.len() >= cap {
                    ring.pop_front();
                }
                ring.push_back(sample);
            }
        }
        Ok(grouped)
    }

    fn has_extended_history_columns(&self) -> Result<bool, StoreError> {
        let mut stmt = self.conn.prepare("PRAGMA table_info(run_history)")?;
        let columns: HashSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<_, _>>()?;
        Ok(EXTENDED_HISTORY_COLUMNS
            .iter()
            .all(|name| columns.contains(*name)))
    }

    /// Retrieves a stored diagnosis payload by job/lease identifier.
    pub fn get_diagnosis(&self, job_id: &str) -> Result<Option<DiagnosisPayload>, StoreError> {
        let json: Option<String> = self
            .conn
            .query_row(
                "SELECT payload_json FROM job_diagnostics WHERE job_id = ?1",
                params![job_id],
                |row| row.get(0),
            )
            .optional()?;
        match json {
            Some(raw) => Ok(Some(serde_json::from_str(&raw)?)),
            None => Ok(None),
        }
    }

    /// Returns the most recently persisted diagnosis payload, if any.
    pub fn get_latest_diagnosis(&self) -> Result<Option<DiagnosisPayload>, StoreError> {
        let json: Option<String> = self
            .conn
            .query_row(
                "SELECT payload_json FROM job_diagnostics ORDER BY recorded_at_unix_s DESC, rowid DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?;
        match json {
            Some(raw) => Ok(Some(serde_json::from_str(&raw)?)),
            None => Ok(None),
        }
    }

    /// Compacts history by age and per-fingerprint cap, prioritizing usable estimator samples.
    pub fn compact(
        &mut self,
        max_samples_per_fingerprint: usize,
        retention_days: u32,
        now_unix_s: i64,
    ) -> Result<CompactionStats, StoreError> {
        let retention_secs = i64::from(retention_days).saturating_mul(86_400);
        let cutoff = now_unix_s.saturating_sub(retention_secs);
        let keep_cap = i64::try_from(max_samples_per_fingerprint.max(1)).unwrap_or(i64::MAX);

        let tx = self.conn.transaction()?;
        let pruned_expired_runs = tx.execute(
            "DELETE FROM run_history WHERE recorded_at_unix_s < ?1",
            params![cutoff],
        )?;
        let pruned_expired_diagnostics = tx.execute(
            "DELETE FROM job_diagnostics WHERE recorded_at_unix_s < ?1",
            params![cutoff],
        )?;

        let fingerprints: Vec<String> = {
            let mut stmt = tx.prepare("SELECT DISTINCT fingerprint_key FROM run_history")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let mut pruned_excess_samples = 0usize;
        for fp_key in fingerprints {
            let removed = tx.execute(
                "DELETE FROM run_history
                 WHERE fingerprint_key = ?1
                   AND id NOT IN (
                       SELECT id FROM run_history
                       WHERE fingerprint_key = ?1
                       ORDER BY (outcome_class = ?3 AND peak_mb > 0
                           AND (observation_status IS NULL OR observation_status = ?4)) DESC,
                           id DESC
                       LIMIT ?2
                   )",
                params![
                    fp_key,
                    keep_cap,
                    OutcomeClass::Passed.as_str(),
                    ObservationStatus::Success.as_str()
                ],
            )?;
            pruned_excess_samples = pruned_excess_samples.saturating_add(removed);
        }

        tx.commit()?;
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");

        Ok(CompactionStats {
            pruned_excess_samples,
            pruned_expired_runs,
            pruned_expired_diagnostics,
        })
    }
}

fn previous_outcome_for_tree(
    conn: &Connection,
    fingerprint_key: &str,
    workers: i64,
    tree: &str,
) -> Result<Option<String>, StoreError> {
    Ok(conn
        .query_row(
            "SELECT runs.outcome_class FROM run_history AS runs
         JOIN run_git_tree AS trees ON trees.run_id = runs.id
         WHERE runs.fingerprint_key = ?1 AND runs.allocated_workers = ?2 AND trees.tree_hash = ?3
         ORDER BY runs.id DESC LIMIT 1",
            params![fingerprint_key, workers, tree],
            |row| row.get(0),
        )
        .optional()?)
}

fn write_diagnosis(
    conn: &Connection,
    diagnosis: &DiagnosisPayload,
    fingerprint_key: &str,
    outcome: &str,
    recorded_at_unix_s: i64,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO job_diagnostics (
             job_id, fingerprint_key, session_id, outcome_class,
             payload_json, recorded_at_unix_s
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(job_id) DO UPDATE SET
             outcome_class = excluded.outcome_class,
             payload_json = excluded.payload_json,
             recorded_at_unix_s = excluded.recorded_at_unix_s",
        params![
            diagnosis.job_id.as_str(),
            fingerprint_key,
            diagnosis.session_id.as_str(),
            outcome,
            serde_json::to_string(diagnosis)?,
            recorded_at_unix_s,
        ],
    )?;
    Ok(())
}

/// Columns added by the backward-compatible observation-metadata migration.
const EXTENDED_HISTORY_COLUMNS: [&str; 5] = [
    "toolchain",
    "profile",
    "cache_mode",
    "worker_cap",
    "observation_status",
];

fn legacy_observation_status(outcome: &str, peak_mb: u64) -> ObservationStatus {
    match OutcomeClass::parse(outcome) {
        Some(class) => ObservationStatus::from_outcome(class, peak_mb, false),
        None if peak_mb == 0 => ObservationStatus::MissingPeak,
        None => ObservationStatus::Failed,
    }
}

fn legacy_sample_from_row(
    row: &rusqlite::Row<'_>,
    offset: usize,
) -> rusqlite::Result<HistoricalRunSample> {
    let workers = u32::try_from(row.get::<_, i64>(offset)?.max(1)).unwrap_or(1);
    let peak_mb = u64::try_from(row.get::<_, i64>(offset + 1)?.max(0)).unwrap_or(0);
    let outcome: String = row.get(offset + 2)?;
    Ok(HistoricalRunSample {
        allocated_workers: workers,
        peak_mb,
        context: ObservationContext::default(),
        status: legacy_observation_status(&outcome, peak_mb),
    })
}

fn extended_sample_from_row(
    row: &rusqlite::Row<'_>,
    offset: usize,
) -> rusqlite::Result<HistoricalRunSample> {
    let workers = u32::try_from(row.get::<_, i64>(offset)?.max(1)).unwrap_or(1);
    let peak_mb = u64::try_from(row.get::<_, i64>(offset + 1)?.max(0)).unwrap_or(0);
    let outcome: String = row.get(offset + 2)?;
    let toolchain: Option<String> = row.get(offset + 3)?;
    let profile: Option<String> = row.get(offset + 4)?;
    let cache_mode: Option<String> = row.get(offset + 5)?;
    let worker_cap = row
        .get::<_, Option<i64>>(offset + 6)?
        .and_then(|cap| u32::try_from(cap).ok());
    let raw_status: Option<String> = row.get(offset + 7)?;
    let status = raw_status
        .as_deref()
        .and_then(ObservationStatus::parse)
        .unwrap_or_else(|| legacy_observation_status(&outcome, peak_mb));
    Ok(HistoricalRunSample {
        allocated_workers: workers,
        peak_mb,
        context: ObservationContext::bounded(
            toolchain.as_deref(),
            profile.as_deref(),
            cache_mode.as_deref(),
            worker_cap,
        ),
        status,
    })
}

/// Builds the canonical storage key for a command [`Fingerprint`].
#[must_use]
pub fn fingerprint_storage_key(fp: &Fingerprint) -> String {
    format!(
        "{}\x1f{}\x1f{}\x1f{}",
        fp.repo_id, fp.runner, fp.subcommand, fp.normalized_target
    )
}

fn is_corruption_error(err: &StoreError) -> bool {
    match err {
        StoreError::Corrupt(_) => true,
        StoreError::Sqlite(sql_err) => !matches!(
            sql_err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
        ),
        StoreError::Io(_) | StoreError::Json(_) | StoreError::Migration(_) => false,
    }
}

fn open_verified_connection(path: &Path) -> Result<Connection, StoreError> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        "PRAGMA busy_timeout = 3000;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;",
    )?;

    let mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        let _: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    }

    let check: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    if check != "ok" {
        return Err(StoreError::Corrupt(check));
    }

    conn.execute_batch(SCHEMA_SQL)?;
    migrate_run_history(&conn)?;
    conn.execute(
        "INSERT OR IGNORE INTO schema_meta (key, value) VALUES ('schema_version', ?1)",
        params![STORE_SCHEMA_VERSION],
    )?;
    Ok(conn)
}

/// Adds optional observation-metadata columns to databases created by older builds.
///
/// Existing rows keep `NULL` in the new columns, and loaders derive their historic status from
/// `outcome_class` and `peak_mb`. Migration failures are reported separately from corruption so
/// a transient alter failure cannot quarantine the user's database.
fn migrate_run_history(conn: &Connection) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("PRAGMA table_info(run_history)")
        .map_err(|err| StoreError::Migration(err.to_string()))?;
    let columns: HashSet<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|err| StoreError::Migration(err.to_string()))?
        .collect::<Result<_, _>>()
        .map_err(|err| StoreError::Migration(err.to_string()))?;
    drop(stmt);

    let additions = [
        (
            "toolchain",
            "ALTER TABLE run_history ADD COLUMN toolchain TEXT",
        ),
        ("profile", "ALTER TABLE run_history ADD COLUMN profile TEXT"),
        (
            "cache_mode",
            "ALTER TABLE run_history ADD COLUMN cache_mode TEXT",
        ),
        (
            "worker_cap",
            "ALTER TABLE run_history ADD COLUMN worker_cap INTEGER",
        ),
        (
            "observation_status",
            "ALTER TABLE run_history ADD COLUMN observation_status TEXT",
        ),
    ];
    for (name, ddl) in additions {
        if !columns.contains(name) {
            conn.execute(ddl, [])
                .map_err(|err| StoreError::Migration(err.to_string()))?;
        }
    }
    Ok(())
}

fn ensure_private_parent_dir(path: &Path) -> Result<(), StoreError> {
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(());
    };
    fs::create_dir_all(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn restrict_db_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        if let Some(raw) = path.to_str() {
            for suffix in ["-wal", "-shm"] {
                let sidecar = PathBuf::from(format!("{raw}{suffix}"));
                if sidecar.exists() {
                    let _ = fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o600));
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn quarantine_corrupt_db(path: &Path) -> Result<PathBuf, StoreError> {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.db");
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    let mut target = parent.join(format!("{file_name}.corrupt.{ts}"));
    for attempt in 1..=100u32 {
        if !target.exists() {
            break;
        }
        target = parent.join(format!("{file_name}.corrupt.{ts}.{attempt}"));
    }

    fs::rename(path, &target)?;

    // Move or remove stale WAL/SHM sidecars so the freshly recreated DB starts clean.
    if let Some(raw) = path.to_str() {
        for suffix in ["-wal", "-shm"] {
            let sidecar = PathBuf::from(format!("{raw}{suffix}"));
            if sidecar.exists() {
                let target_sidecar = PathBuf::from(format!("{}{}", target.display(), suffix));
                if fs::rename(&sidecar, &target_sidecar).is_err() {
                    let _ = fs::remove_file(&sidecar);
                }
            }
        }
    }

    Ok(target)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;
    use tinycorgi_protocol::{
        ExecutionSummary, LeaseId, ObservationContext, ObservationStatus, RecommendedAction,
        RecommendedActionType, SessionId,
    };

    use super::*;

    fn sample_fp(name: &str) -> Fingerprint {
        Fingerprint {
            repo_id: "repo_store".to_string(),
            runner: "cargo".to_string(),
            subcommand: "test".to_string(),
            normalized_target: name.to_string(),
        }
    }

    fn sample_diag(job_id: &str, fp: &Fingerprint) -> DiagnosisPayload {
        DiagnosisPayload {
            schema_version: 1,
            job_id: LeaseId::try_new(job_id.to_string()).expect("lease id"),
            session_id: SessionId::try_new("s_store").expect("session id"),
            fingerprint: fp.clone(),
            execution: ExecutionSummary {
                measurements: None,
                queue_ms: None,
                queue_reason: None,
                peak_mb: None,
                command: vec!["cargo".to_string(), "test".to_string()],
                cwd: "/tmp/repo".to_string(),
                allocated_workers: 4,
                explicit_workers: None,
                forecast_mb: None,
                reservation_mb: 1024,
                memory_high_mb: None,
                memory_max_mb: None,
                duration_ms: 450,
                exit_code: Some(0),
                signal: None,
            },
            classification: OutcomeClass::Passed,
            retried: false,
            flaky_candidate: false,
            evidence: Vec::new(),
            recommended_action: RecommendedAction {
                action_type: RecommendedActionType::None,
                suggested_workers: None,
                suggested_locks: Vec::new(),
                message: String::new(),
            },
        }
    }

    #[test]
    fn busy_and_full_writes_roll_back_before_retry() -> Result<(), StoreError> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("state.db");
        let mut store = HistoryStore::open_or_recover(&path)?.store;
        store.conn.busy_timeout(std::time::Duration::ZERO)?;
        let fp = sample_fp("transaction");
        let mut diagnosis = sample_diag("tc_write_1", &fp);
        // Force overflow pages in the second insert without filling the host disk.
        diagnosis.recommended_action.message = "x".repeat(256 * 1024);
        let run = RecordedRun {
            lease_id: diagnosis.job_id.as_str(),
            fingerprint: &fp,
            session_id: "s_store",
            allocated_workers: 4,
            peak_mb: 880,
            duration_ms: 450,
            outcome_class: OutcomeClass::Passed,
            diagnosis: Some(&diagnosis),
            recorded_at_unix_s: 1_700_000_000,
        };
        let writer = Connection::open(&path)?;
        writer.execute_batch("BEGIN IMMEDIATE")?;
        assert!(matches!(store.record_run(&run), Err(StoreError::Sqlite(e))
            if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)));
        writer.execute_batch("ROLLBACK")?;
        store.conn.execute_batch("PRAGMA max_page_count = 1")?;
        assert!(matches!(store.record_run(&run), Err(StoreError::Sqlite(e))
            if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull)));
        assert_eq!(store.load_samples_for_fingerprint(&fp, 10)?.len(), 0);
        assert_eq!(store.get_diagnosis(run.lease_id)?, None);
        store.conn.execute_batch("PRAGMA max_page_count = 4096")?;
        store.record_run(&run)?;
        let reader = HistoryStore::open_read_only(&path)?;
        assert_eq!(reader.load_samples_for_fingerprint(&fp, 10)?.len(), 1);
        assert_eq!(
            reader.get_diagnosis(run.lease_id)?.as_ref(),
            Some(&diagnosis)
        );
        Ok(())
    }

    #[test]
    fn store_corrupt_file_auto_recovers_without_blocking() {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = tmp.path().join("sub/state.db");
        fs::create_dir_all(db_path.parent().expect("parent")).expect("mkdir");
        fs::write(&db_path, b"not-a-valid-sqlite-database-file-0000").expect("write garbage");
        fs::write(format!("{}-wal", db_path.display()), b"garbage-wal").expect("write garbage wal");

        let opened = HistoryStore::open_or_recover(&db_path).expect("self-healing open succeeds");
        assert!(opened.recovered_from_corrupt);
        let q = opened.quarantined_path.expect("quarantined path recorded");
        assert!(q.exists(), "corrupt artifact must be preserved at {q:?}");
        assert!(
            db_path.exists(),
            "clean replacement database must be created"
        );

        let mut store = opened.store;
        let fp = sample_fp("all");
        let diag = sample_diag("tc_recover_1", &fp);
        store
            .record_run(&RecordedRun {
                lease_id: "tc_recover_1",
                fingerprint: &fp,
                session_id: "s_store",
                allocated_workers: 4,
                peak_mb: 880,
                duration_ms: 450,
                outcome_class: OutcomeClass::Passed,
                diagnosis: Some(&diag),
                recorded_at_unix_s: 1_700_000_000,
            })
            .expect("insert after recovery succeeds");

        let loaded = store
            .load_samples_for_fingerprint(&fp, 100)
            .expect("query samples");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].peak_mb, 880);
        let got_diag = store
            .get_diagnosis("tc_recover_1")
            .expect("query diag")
            .expect("diag exists");
        assert_eq!(got_diag.execution.duration_ms, 450);
    }

    fn seed_efficiency_history(store: &HistoryStore) {
        for i in 0..=102i64 {
            let id = format!("tc_stats_{i}");
            let session = if i == 102 { "other" } else { "s_store" };
            let outcome = if i == 0 { "Cancelled" } else { "Passed" };
            store
                .conn
                .execute(
                    "INSERT INTO run_history (
                        lease_id, fingerprint_key, repo_id, runner, subcommand,
                        normalized_target, session_id, allocated_workers, peak_mb,
                        duration_ms, outcome_class, recorded_at_unix_s
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    rusqlite::params![
                        id.as_str(),
                        "fp",
                        "repo_store",
                        "cargo",
                        "test",
                        "efficiency",
                        session,
                        2i64,
                        512i64,
                        30i64,
                        outcome,
                        100i64
                    ],
                )
                .expect("insert run fixture");
            if i != 99 {
                let payload = if i == 0 {
                    serde_json::json!({
                        "execution": {
                            "queue_ms": 0,
                            "queue_reason": "lock 'build' held by another lease",
                            "reservation_mb": 1024,
                            "measurements": {
                                "granted_mb": 256,
                                "cpu_usage_usec": 0,
                                "reclaim_confirmed": false
                            }
                        }
                    })
                } else {
                    serde_json::json!({
                        "execution": {
                            "queue_ms": i,
                            "queue_reason": "",
                            "reservation_mb": 1024
                        }
                    })
                };
                store
                    .conn
                    .execute(
                        "INSERT INTO job_diagnostics (
                            job_id, fingerprint_key, session_id, outcome_class,
                            payload_json, recorded_at_unix_s
                        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        rusqlite::params![
                            id.as_str(),
                            "fp",
                            session,
                            outcome,
                            payload.to_string(),
                            100i64
                        ],
                    )
                    .expect("insert diagnostic fixture");
            }
        }
        store
            .conn
            .execute(
                "UPDATE job_diagnostics SET payload_json='{' WHERE job_id='tc_stats_100'",
                rusqlite::params![],
            )
            .expect("corrupt diagnostic");
        store
            .conn
            .execute(
                "UPDATE job_diagnostics SET payload_json=?1 WHERE job_id='tc_stats_101'",
                [r#"{"execution":{"queue_ms":true,"reservation_mb":"1024","measurements":{"reclaim_confirmed":1,"cpu_usage_usec":-1}}}"#],
            )
            .expect("invalid telemetry");
    }

    #[test]
    fn efficiency_uses_filtered_observations_and_preserves_unknowns() {
        let tmp = TempDir::new().expect("tempdir");
        let store = HistoryStore::open_or_recover(&tmp.path().join("history.db"))
            .expect("open history")
            .store;
        seed_efficiency_history(&store);
        let query = |since| {
            store
                .detailed_stats(since, Some("s_store"), Some("cargo"), false, true)
                .expect("filtered stats")
                .efficiency
                .expect("efficiency requested")
        };
        let data = query(100);
        assert_eq!(
            (
                data.queue_samples,
                data.queue_p50_ms,
                data.queue_p95_ms,
                data.queue_p99_ms
            ),
            (99, Some(49), Some(94), Some(98))
        );
        assert_eq!((data.queue_reason_samples, data.lock_waits), (1, Some(1)));
        assert_eq!((data.worker_samples, data.mean_workers), (102, Some(2.0)));
        assert_eq!(
            (data.reservation_samples, data.mean_peak_to_reserved),
            (99, Some(0.5))
        );
        assert_eq!(
            (data.forecast_samples, data.mean_absolute_grant_error_mb),
            (1, Some(256.0))
        );
        assert_eq!((data.underestimated, data.overestimated), (1, 0));
        assert_eq!((data.cpu_samples, data.mean_cpu_usage_usec), (1, Some(0.0)));
        store.conn.execute("UPDATE job_diagnostics SET payload_json=json_set(payload_json,'$.execution.measurements.granted_mb',640) WHERE job_id='tc_stats_1'", []).expect("add overestimate");
        let paired = store
            .detailed_stats(100, Some("s_store"), Some("cargo"), true, true)
            .expect("grouped errors");
        let errors = paired.efficiency.expect("measurements");
        assert_eq!((errors.underestimated, errors.overestimated), (1, 1));
        assert_eq!(errors.mean_absolute_grant_error_mb, Some(192.0));
        assert_eq!(paired.workers[0].forecast_samples, Some(2));
        assert_eq!(paired.workers[0].mean_absolute_grant_error_mb, Some(192.0));
        assert_eq!((data.reclaim_samples, data.reclaim_confirmed), (1, Some(0)));
        assert_eq!(data.cancelled, Some(1));
        assert_eq!(data.fail_open_runs, None);
        let empty = query(101);
        assert_eq!(
            (empty.cancelled, empty.lock_waits, empty.reclaim_confirmed),
            (None, None, None)
        );
    }

    #[test]
    fn estimator_ignores_failed_history_after_reopen() {
        let tmp = TempDir::new().expect("tempdir");
        let db = tmp.path().join("history.db");
        let fp = sample_fp("mixed-outcomes");
        let mut store = HistoryStore::open_or_recover(&db)
            .expect("open history")
            .store;
        for (id, peak_mb, outcome_class) in [
            ("passed", 100, OutcomeClass::Passed),
            ("failed", 2_000, OutcomeClass::OomKilledUnknown),
        ] {
            store
                .record_run(&RecordedRun {
                    lease_id: id,
                    fingerprint: &fp,
                    session_id: "history_test",
                    allocated_workers: 1,
                    peak_mb,
                    duration_ms: 100,
                    outcome_class,
                    diagnosis: None,
                    recorded_at_unix_s: 1_800_000_000,
                })
                .expect("record run");
        }
        drop(store);
        let mut store = HistoryStore::open_or_recover(&db)
            .expect("reopen history")
            .store;
        let summary = store
            .detailed_stats(0, Some("history_test"), None, true, true)
            .expect("read summary");
        assert_eq!(summary.runs, 2);
        assert_eq!(summary.peak_p95_mb, Some(2000));
        assert_eq!(summary.workers[0].runs, 2);
        assert_eq!(
            summary
                .efficiency
                .expect("efficiency requested")
                .queue_p95_ms,
            None
        );
        assert_eq!(
            store
                .run_stats(0, Some("missing"), None)
                .expect("empty result")
                .duration_p50_ms,
            None
        );
        let samples = store
            .load_samples_for_fingerprint(&fp, 100)
            .expect("load history");
        let preloaded = store.load_all_recent_samples(100).expect("preload history");
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].peak_mb, 100);
        assert!(preloaded[&fp].iter().eq(samples.iter()));

        let stats = store
            .compact(1, 7, 1_800_000_000)
            .expect("compact mixed outcomes");
        assert_eq!(stats.pruned_excess_samples, 1);
        assert_eq!(
            store
                .load_samples_for_fingerprint(&fp, 100)
                .expect("compacted samples"),
            samples
        );
    }

    #[test]
    fn store_compaction_respects_retention_and_100_sample_cap() {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = tmp.path().join("state.db");
        let mut store = HistoryStore::open_or_recover(&db_path)
            .expect("open clean store")
            .store;

        let fp_hot = sample_fp("hot");
        let fp_stale = sample_fp("stale");
        let now = 1_800_000_000i64;
        let old_ts = now - (15 * 86_400);

        for i in 1..=135u64 {
            store
                .record_run(&RecordedRun {
                    lease_id: &format!("tc_hot_{i}"),
                    fingerprint: &fp_hot,
                    session_id: "s_store",
                    allocated_workers: 4,
                    peak_mb: 100 + i,
                    duration_ms: 100,
                    outcome_class: OutcomeClass::Passed,
                    diagnosis: None,
                    recorded_at_unix_s: now - 60,
                })
                .expect("record hot sample");
        }

        for i in 1..=10u64 {
            let id = format!("tc_old_{i}");
            let diag = sample_diag(&id, &fp_stale);
            store
                .record_run(&RecordedRun {
                    lease_id: &id,
                    fingerprint: &fp_stale,
                    session_id: "s_store",
                    allocated_workers: 2,
                    peak_mb: 500 + i,
                    duration_ms: 50,
                    outcome_class: OutcomeClass::Passed,
                    diagnosis: Some(&diag),
                    recorded_at_unix_s: old_ts,
                })
                .expect("record stale sample");
        }

        let summary = store
            .compact(DEFAULT_MAX_SAMPLES_PER_FINGERPRINT, 14, now)
            .expect("compact succeeds");
        assert_eq!(summary.pruned_expired_runs, 10);
        assert_eq!(summary.pruned_expired_diagnostics, 10);
        assert_eq!(summary.pruned_excess_samples, 35);

        let hot_samples = store
            .load_samples_for_fingerprint(&fp_hot, 200)
            .expect("load hot");
        assert_eq!(hot_samples.len(), 100);
        // Oldest kept sample must be 100 + 36 = 136, newest 235.
        assert_eq!(hot_samples[0].peak_mb, 136);
        assert_eq!(hot_samples[99].peak_mb, 235);

        let stale_samples = store
            .load_samples_for_fingerprint(&fp_stale, 200)
            .expect("load stale");
        assert_eq!(
            stale_samples.len(),
            0,
            "stale samples remain: {stale_samples:?}"
        );
        assert!(
            store
                .get_diagnosis("tc_old_1")
                .expect("get old diag")
                .is_none()
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn legacy_history_schema_migrates_and_stays_readable() {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = tmp.path().join("legacy.db");
        let fp = sample_fp("legacy-schema");
        let fp_key = fingerprint_storage_key(&fp);
        {
            let conn = Connection::open(&db_path).expect("create legacy db");
            conn.execute_batch(
                "CREATE TABLE run_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    lease_id TEXT NOT NULL,
                    fingerprint_key TEXT NOT NULL,
                    repo_id TEXT NOT NULL,
                    runner TEXT NOT NULL,
                    subcommand TEXT NOT NULL,
                    normalized_target TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    allocated_workers INTEGER NOT NULL,
                    peak_mb INTEGER NOT NULL,
                    duration_ms INTEGER NOT NULL,
                    outcome_class TEXT NOT NULL,
                    recorded_at_unix_s INTEGER NOT NULL
                );",
            )
            .expect("legacy schema");
            for (id, peak_mb, outcome, recorded_at) in [
                ("tc_legacy_1", 800_i64, "Passed", 1_i64),
                ("tc_legacy_2", 0, "Passed", 2),
                ("tc_legacy_3", 2_000, "OomKilled.Unknown", 3),
                ("tc_legacy_4", 900, "TestFailure", 4),
            ] {
                conn.execute(
                    "INSERT INTO run_history (
                        lease_id, fingerprint_key, repo_id, runner, subcommand,
                        normalized_target, session_id, allocated_workers, peak_mb,
                        duration_ms, outcome_class, recorded_at_unix_s
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    params![
                        id,
                        &fp_key,
                        &fp.repo_id,
                        &fp.runner,
                        &fp.subcommand,
                        &fp.normalized_target,
                        "s_legacy",
                        4_i64,
                        peak_mb,
                        100_i64,
                        outcome,
                        recorded_at
                    ],
                )
                .expect("insert legacy row");
            }
        }

        let legacy = HistoryStore::open_read_only(&db_path).expect("open legacy read-only");
        assert_eq!(
            legacy
                .load_samples_for_fingerprint(&fp, 100)
                .expect("legacy calibratable samples"),
            vec![HistoricalRunSample::uncensored(4, 800)]
        );
        let legacy_observations = legacy
            .load_observations_for_fingerprint(&fp, 100)
            .expect("legacy observations");
        assert_eq!(
            legacy_observations
                .iter()
                .map(|sample| sample.status)
                .collect::<Vec<_>>(),
            vec![
                ObservationStatus::Success,
                ObservationStatus::MissingPeak,
                ObservationStatus::Oom,
                ObservationStatus::Failed,
            ]
        );

        let opened = HistoryStore::open_or_recover(&db_path).expect("migrate legacy db");
        assert!(!opened.recovered_from_corrupt);
        let store = opened.store;
        assert_eq!(
            store
                .load_samples_for_fingerprint(&fp, 100)
                .expect("migrated calibratable samples"),
            vec![HistoricalRunSample::uncensored(4, 800)]
        );
        let observations = store
            .load_observations_for_fingerprint(&fp, 100)
            .expect("migrated observations");
        assert_eq!(
            observations
                .iter()
                .map(|sample| (sample.peak_mb, sample.status, sample.context.is_empty()))
                .collect::<Vec<_>>(),
            vec![
                (800, ObservationStatus::Success, true),
                (0, ObservationStatus::MissingPeak, true),
                (2_000, ObservationStatus::Oom, true),
                (900, ObservationStatus::Failed, true),
            ]
        );
        let preloaded = store
            .load_all_recent_samples(100)
            .expect("preload migrated");
        assert_eq!(
            preloaded[&fp].iter().cloned().collect::<Vec<_>>(),
            vec![HistoricalRunSample::uncensored(4, 800)]
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn observation_context_round_trips_and_filters_censored_rows() {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = tmp.path().join("observations.db");
        let mut store = HistoryStore::open_or_recover(&db_path)
            .expect("open history")
            .store;
        let fp = sample_fp("observations");
        let context =
            ObservationContext::bounded(Some("cargo"), Some("unit-tests"), Some("warm"), Some(8));
        let raw_context = ObservationContext {
            toolchain: Some("cargo test -- --secret-token".to_string()),
            profile: Some("/home/dev/private-repo".to_string()),
            cache_mode: Some("cold".to_string()),
            worker_cap: Some(0),
        };

        let mut record = |id: &str,
                          outcome: OutcomeClass,
                          peak_mb: u64,
                          stored_context: &ObservationContext,
                          memory_capped: bool,
                          timestamp: i64| {
            store
                .record_run_with_observation(
                    &RecordedRun {
                        lease_id: id,
                        fingerprint: &fp,
                        session_id: "s_observations",
                        allocated_workers: 4,
                        peak_mb,
                        duration_ms: 100,
                        outcome_class: outcome,
                        diagnosis: None,
                        recorded_at_unix_s: timestamp,
                    },
                    &RecordedObservation {
                        context: stored_context,
                        memory_capped,
                    },
                )
                .expect("record observation");
        };
        record("pass", OutcomeClass::Passed, 1_200, &context, false, 10);
        record("capped", OutcomeClass::Passed, 600, &context, true, 11);
        record(
            "oom",
            OutcomeClass::OomKilledUnknown,
            5_000,
            &context,
            false,
            12,
        );
        record(
            "pressure",
            OutcomeClass::OomKilledEnvironmentalPressure,
            4_000,
            &context,
            false,
            13,
        );
        record("missing", OutcomeClass::Passed, 0, &context, false, 14);
        record(
            "failed",
            OutcomeClass::TestFailure,
            900,
            &context,
            false,
            15,
        );
        record(
            "sanitized",
            OutcomeClass::Passed,
            700,
            &raw_context,
            false,
            16,
        );

        let calibratable = store
            .load_samples_for_fingerprint(&fp, 100)
            .expect("load calibratable");
        assert_eq!(
            calibratable
                .iter()
                .map(|sample| sample.peak_mb)
                .collect::<Vec<_>>(),
            vec![1_200, 700]
        );
        assert!(
            calibratable
                .iter()
                .all(|sample| sample.status == ObservationStatus::Success)
        );
        assert_eq!(calibratable[0].context, context);
        assert_eq!(
            calibratable[1].context,
            ObservationContext::bounded(None, None, Some("cold"), None)
        );

        let observations = store
            .load_observations_for_fingerprint(&fp, 100)
            .expect("load observations");
        assert_eq!(
            observations
                .iter()
                .map(|sample| sample.status)
                .collect::<Vec<_>>(),
            vec![
                ObservationStatus::Success,
                ObservationStatus::MemoryCapped,
                ObservationStatus::Oom,
                ObservationStatus::PressureFailure,
                ObservationStatus::MissingPeak,
                ObservationStatus::Failed,
                ObservationStatus::Success,
            ]
        );
        assert_eq!(observations[0].context, context);

        let stored_raw = store
            .conn
            .query_row(
                "SELECT toolchain, profile, cache_mode, worker_cap, observation_status
                 FROM run_history WHERE lease_id = 'sanitized'",
                [],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                    ))
                },
            )
            .expect("query sanitized row");
        assert_eq!(
            stored_raw,
            (
                None,
                None,
                Some("cold".to_string()),
                None,
                Some("success".to_string()),
            ),
            "raw command/cwd-like labels and zero worker caps must not persist"
        );

        let preloaded = store.load_all_recent_samples(100).expect("preload history");
        assert_eq!(
            preloaded[&fp]
                .iter()
                .map(|sample| sample.peak_mb)
                .collect::<Vec<_>>(),
            vec![1_200, 700]
        );
    }
}
