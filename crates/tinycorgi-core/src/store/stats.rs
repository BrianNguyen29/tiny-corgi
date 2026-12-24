//! Read-only aggregation of retained history and optional diagnostic measurements.
use super::{HistoryStore, StoreError};
use rusqlite::{OptionalExtension, params};
use tinycorgi_protocol::OutcomeClass;

// Unknown and invalid grants stay NULL, including older diagnostics without measurements.
const FORECAST_ERROR: &str =
    "CASE WHEN peak_mb>0 AND json_type(doc,'$.execution.measurements.granted_mb')='integer'
    AND typeof(doc->>'$.execution.measurements.granted_mb')='integer'
    AND doc->>'$.execution.measurements.granted_mb'>0
    THEN peak_mb-(doc->>'$.execution.measurements.granted_mb') END";

/// Summary limited to retained, completed runs, excluding admission-only records.
#[derive(Default, serde::Serialize)]
pub struct RunStats {
    /// Total rows matching the filters.
    pub runs: i64,
    /// Successful executions.
    pub passed: i64,
    /// Number of nonzero peak observations.
    pub measured_peaks: i64,
    /// Median execution time in milliseconds.
    pub duration_p50_ms: Option<i64>,
    /// Nearest-rank 95th percentile execution time.
    pub duration_p95_ms: Option<i64>,
    /// Nearest-rank 95th percentile observed memory peak.
    pub peak_p95_mb: Option<i64>,
    /// Optional worker groups, keyed by runner then worker count.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub workers: Vec<WorkerStats>,
    /// Optional queue and reservation observations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub efficiency: Option<Efficiency>,
    /// Counts by recorded outcome.
    pub outcomes: std::collections::BTreeMap<String, i64>,
}

/// Observations retained for a runner and worker count.
#[derive(serde::Serialize)]
pub struct WorkerStats {
    /// Runner name.
    pub runner: String,
    /// Granted workers.
    pub workers: i64,
    /// Completed runs.
    pub runs: i64,
    /// Average elapsed milliseconds across matching runs.
    pub mean_duration_ms: f64,
    /// Mean absolute error in MiB when efficiency measurements are requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean_absolute_grant_error_mb: Option<f64>,
    /// Count of pairs used to compute the mean error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forecast_samples: Option<i64>,
}

/// Only observed pairs enter the averages. Older payloads may lack timing data.
#[derive(Default, serde::Serialize)]
pub struct Efficiency {
    /// Nearest rank median queue time.
    pub queue_p50_ms: Option<i64>,
    /// Nearest rank queue p99.
    pub queue_p99_ms: Option<i64>,
    /// Runs with a nonempty final queue notice.
    pub queue_reason_samples: i64,
    /// Final notices reporting lock contention.
    pub lock_waits: Option<i64>,
    /// Peaks paired with an original grant.
    pub forecast_samples: i64,
    /// Observed peaks above the initial grant.
    pub underestimated: i64,
    /// Observed peaks below the initial grant.
    pub overestimated: i64,
    /// Mean absolute difference between peak and original grant.
    pub mean_absolute_grant_error_mb: Option<f64>,
    /// Runs with scope CPU counters.
    pub cpu_samples: i64,
    /// Mean cumulative scope CPU time per measured run.
    pub mean_cpu_usage_usec: Option<f64>,
    /// Runs with a positive allocation.
    pub worker_samples: i64,
    /// Mean allocated worker count.
    pub mean_workers: Option<f64>,
    /// Cancelled outcomes among all selected runs.
    pub cancelled: Option<i64>,
    /// Client cleanup confirmations, including negative observations.
    pub reclaim_samples: i64,
    /// Successful local cleanups.
    pub reclaim_confirmed: Option<i64>,
    /// Unmanaged executions bypass the history store.
    pub fail_open_runs: Option<i64>,
    /// Number of observed queue times.
    pub queue_samples: i64,
    /// Average queue time in ms.
    pub mean_queue_ms: Option<f64>,
    /// Nearest rank queue p95 in ms.
    pub queue_p95_ms: Option<i64>,
    /// Number of measured peaks paired with a reservation.
    pub reservation_samples: i64,
    /// Average peak divided by the held reservation.
    pub mean_peak_to_reserved: Option<f64>,
    /// Measured peaks exceeding the held reservation.
    pub over_reservation: i64,
}

impl Efficiency {
    fn query(
        tx: &rusqlite::Transaction<'_>,
        selected: &str,
        filters: impl rusqlite::Params,
    ) -> rusqlite::Result<Self> {
        // Materialize only scalar observations. Never sort or retain the payload text.
        let sql = format!("{selected}, source AS (
                SELECT peak_mb, allocated_workers, runs.outcome_class,
                    CASE WHEN json_valid(payload_json) THEN payload_json END AS doc
                FROM runs LEFT JOIN job_diagnostics ON job_id=lease_id
            ), observations AS MATERIALIZED (
                SELECT allocated_workers, outcome_class,
                    CASE WHEN json_type(doc,'$.execution.queue_ms')='integer'
                        AND typeof(doc->>'$.execution.queue_ms')='integer'
                        AND doc->>'$.execution.queue_ms'>=0 THEN doc->>'$.execution.queue_ms' END AS wait_ms,
                    CASE WHEN json_type(doc,'$.execution.queue_reason')='text'
                        AND length(doc->>'$.execution.queue_reason')>0
                        THEN (doc->>'$.execution.queue_reason') GLOB 'lock ''*'' held by *' END AS locked,
                    CASE WHEN peak_mb>0 AND json_type(doc,'$.execution.reservation_mb')='integer'
                        AND doc->>'$.execution.reservation_mb'>0
                        THEN 1.0*peak_mb/(doc->>'$.execution.reservation_mb') END AS ratio,
                    {FORECAST_ERROR} AS error_mb,
                    CASE WHEN json_type(doc,'$.execution.measurements.cpu_usage_usec')='integer'
                        AND doc->>'$.execution.measurements.cpu_usage_usec'>=0
                        THEN doc->>'$.execution.measurements.cpu_usage_usec' END AS cpu,
                    CASE json_type(doc,'$.execution.measurements.reclaim_confirmed')
                        WHEN 'true' THEN 1 WHEN 'false' THEN 0 END AS reclaimed
                FROM source
            ), ranked AS (
                SELECT wait_ms,row_number() OVER (ORDER BY wait_ms) AS rank,count(*) OVER () AS n
                FROM observations WHERE wait_ms IS NOT NULL
            ), quantiles AS (
                SELECT max(wait_ms) FILTER (WHERE rank<=(n*50+99)/100) AS p50,
                       max(wait_ms) FILTER (WHERE rank<=(n*95+99)/100) AS p95,
                       max(wait_ms) FILTER (WHERE rank<=(n*99+99)/100) AS p99 FROM ranked
            )
            SELECT count(wait_ms),avg(wait_ms), (SELECT p95 FROM quantiles),
                count(ratio),avg(ratio),count(CASE WHEN ratio>1 THEN 1 END),
                (SELECT p50 FROM quantiles),(SELECT p99 FROM quantiles),
                count(locked),NULLIF(sum(locked),0),count(error_mb),avg(abs(error_mb)),
                count(cpu),avg(cpu),count(*) FILTER (WHERE allocated_workers>0),
                avg(allocated_workers) FILTER (WHERE allocated_workers>0),
                sum(outcome_class='Cancelled'),count(reclaimed),sum(reclaimed),
                count(*) FILTER (WHERE error_mb>0),count(*) FILTER (WHERE error_mb<0)
            FROM observations");
        tx.query_row(&sql, filters, |row| {
            Ok(Efficiency {
                queue_samples: row.get(0)?,
                mean_queue_ms: row.get(1)?,
                queue_p95_ms: row.get(2)?,
                reservation_samples: row.get(3)?,
                mean_peak_to_reserved: row.get(4)?,
                over_reservation: row.get(5)?,
                queue_p50_ms: row.get(6)?,
                queue_p99_ms: row.get(7)?,
                queue_reason_samples: row.get(8)?,
                lock_waits: row.get(9)?,
                forecast_samples: row.get(10)?,
                mean_absolute_grant_error_mb: row.get(11)?,
                cpu_samples: row.get(12)?,
                mean_cpu_usage_usec: row.get(13)?,
                worker_samples: row.get(14)?,
                mean_workers: row.get(15)?,
                cancelled: row.get(16)?,
                reclaim_samples: row.get(17)?,
                reclaim_confirmed: row.get(18)?,
                underestimated: row.get(19)?,
                overestimated: row.get(20)?,
                fail_open_runs: None,
            })
        })
    }
}

impl HistoryStore {
    /// Aggregate one consistent SQLite snapshot without loading the full history into Rust.
    pub fn run_stats(
        &self,
        since: i64,
        session: Option<&str>,
        runner: Option<&str>,
    ) -> Result<RunStats, StoreError> {
        self.detailed_stats(since, session, runner, false, false)
    }

    /// Include additional grouped or diagnostic queries on demand.
    pub fn detailed_stats(
        &self,
        since: i64,
        session: Option<&str>,
        runner: Option<&str>,
        compare_workers: bool,
        efficiency: bool,
    ) -> Result<RunStats, StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let filters = params![since, session, runner];
        let selected = "WITH runs AS (SELECT * FROM run_history WHERE recorded_at_unix_s >= ?1
            AND (?2 IS NULL OR session_id = ?2) AND (?3 IS NULL OR runner = ?3))";
        let mut stats = RunStats::default();
        {
            let mut stmt = tx.prepare(&format!("{selected} SELECT outcome_class,count(*),count(CASE WHEN peak_mb>0 THEN 1 END) FROM runs GROUP BY outcome_class"))?;
            let mut rows = stmt.query(filters)?;
            while let Some(row) = rows.next()? {
                let count = row.get::<_, i64>(1)?;
                stats.runs += count;
                stats.measured_peaks += row.get::<_, i64>(2)?;
                stats.outcomes.insert(row.get(0)?, count);
            }
        }
        stats.passed = stats
            .outcomes
            .get(OutcomeClass::Passed.as_str())
            .copied()
            .unwrap_or_default();
        let percentile = |column: &str,
                          condition: &str,
                          count: i64,
                          pct: i64|
         -> rusqlite::Result<Option<i64>> {
            if count == 0 {
                return Ok(None);
            }
            let offset = (count * pct - 1) / 100;
            let sql = format!(
                "{selected} SELECT {column} FROM runs {condition}
                ORDER BY {column} LIMIT 1 OFFSET {offset}"
            );
            tx.query_row(&sql, filters, |row| row.get(0)).optional()
        };
        stats.duration_p50_ms = percentile("duration_ms", "", stats.runs, 50)?;
        stats.duration_p95_ms = percentile("duration_ms", "", stats.runs, 95)?;
        stats.peak_p95_mb = percentile("peak_mb", "WHERE peak_mb > 0", stats.measured_peaks, 95)?;
        if compare_workers {
            let sql = if efficiency {
                format!(
                    "{selected}, pairs AS (SELECT runner, allocated_workers, duration_ms, peak_mb,
                    CASE WHEN json_valid(payload_json) THEN payload_json END AS doc
                    FROM runs LEFT JOIN job_diagnostics ON job_id=lease_id)
                    SELECT runner, allocated_workers, count(*), avg(duration_ms),
                    avg(abs({FORECAST_ERROR})), count({FORECAST_ERROR}) FROM pairs"
                )
            } else {
                format!(
                    "{selected} SELECT runner, allocated_workers, count(*), avg(duration_ms), NULL, NULL FROM runs"
                )
            };
            let mut stmt = tx.prepare(&format!(
                "{sql} GROUP BY runner, allocated_workers ORDER BY runner, allocated_workers"
            ))?;
            stats.workers = stmt
                .query_map(filters, |row| {
                    Ok(WorkerStats {
                        runner: row.get(0)?,
                        workers: row.get(1)?,
                        runs: row.get(2)?,
                        mean_duration_ms: row.get(3)?,
                        mean_absolute_grant_error_mb: row.get(4)?,
                        forecast_samples: row.get(5)?,
                    })
                })?
                .collect::<Result<_, _>>()?;
        }
        if efficiency {
            stats.efficiency = Some(Efficiency::query(&tx, selected, filters)?);
        }
        tx.commit()?;
        Ok(stats)
    }
}
