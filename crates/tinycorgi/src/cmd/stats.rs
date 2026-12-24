//! Read-only summaries of retained managed runs.
use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Args;
use tinycorgi_core::session::resolve_session;
use tinycorgi_core::store::{HistoryStore, RunStats};

#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)] // Independent, composable CLI switches.
pub struct StatsArgs {
    /// Override the local SQLite history path.
    #[arg(long)]
    db: Option<PathBuf>,
    /// Restrict results to this session.
    #[arg(long)]
    session: bool,
    /// Match a runner name exactly.
    #[arg(long)]
    runner: Option<String>,
    /// Rolling interval, such as 24h or 7d.
    #[arg(long, value_parser = interval)]
    since: Option<u64>,
    /// Compare observed durations by runner and worker count.
    #[arg(long)]
    compare_workers: bool,
    /// Show measured queue time and reservation utilization.
    #[arg(long)]
    efficiency: bool,
    /// Output machine-readable aggregates.
    #[arg(long)]
    json: bool,
}

fn interval(value: &str) -> Result<u64, String> {
    let (number, unit) = value.split_at(value.trim_end_matches(['h', 'd']).len());
    let scale = match unit {
        "h" => 3600,
        "d" => 86400,
        _ => return Err("expected hours or days, e.g. 24h or 7d".into()),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .filter(|n| *n > 0)
        .context("expected a positive interval")
        .map_err(|e| e.to_string())
}

pub fn execute(args: StatsArgs) -> anyhow::Result<i32> {
    let path = args.db.unwrap_or_else(HistoryStore::default_db_path);
    let store = HistoryStore::open_read_only(&path)
        .with_context(|| format!("open retained run history {}", path.display()))?;
    let session = if args.session {
        Some(resolve_session(&std::env::current_dir()?).to_string())
    } else {
        None
    };
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let since = now.saturating_sub(args.since.unwrap_or(now));
    let stats = store.detailed_stats(
        i64::try_from(since)?,
        session.as_deref(),
        args.runner.as_deref(),
        args.compare_workers,
        args.efficiency,
    )?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&stats)?);
    } else {
        print!(
            "{}",
            render_stats_text(&stats, args.compare_workers, args.efficiency)
        );
    }
    Ok(0)
}

fn render_stats_text(stats: &RunStats, compare_workers: bool, efficiency: bool) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} retained runs, {} passed, {} measured peaks",
        stats.runs, stats.passed, stats.measured_peaks
    );
    if stats.runs > stats.measured_peaks {
        let _ = writeln!(
            out,
            "Peak evidence missing for {} run(s)",
            stats.runs - stats.measured_peaks
        );
    }
    match (stats.duration_p50_ms, stats.duration_p95_ms) {
        (Some(p50), Some(p95)) => {
            let _ = writeln!(out, "Duration p50 {p50} ms, p95 {p95} ms");
        }
        _ => {
            let _ = writeln!(out, "Duration p50/p95 unavailable (no retained runs)");
        }
    }
    if let Some(peak) = stats.peak_p95_mb {
        let _ = writeln!(out, "Peak memory p95 {peak} MiB");
    } else if stats.measured_peaks == 0 {
        let _ = writeln!(out, "Peak memory p95 unavailable (no measured peaks)");
    } else {
        let _ = writeln!(out, "Peak memory p95 unavailable");
    }
    for group in &stats.workers {
        let _ = writeln!(
            out,
            "{} · {} workers · {} runs · mean {:.1} ms",
            group.runner, group.workers, group.runs, group.mean_duration_ms
        );
        if let (Some(mean), Some(n)) = (group.mean_absolute_grant_error_mb, group.forecast_samples)
        {
            let _ = writeln!(
                out,
                "  Mean absolute grant error {mean:.1} MiB ({n} samples)"
            );
        }
    }
    if compare_workers && stats.workers.is_empty() {
        let _ = writeln!(out, "No worker comparison samples");
    }
    if let Some(data) = &stats.efficiency {
        let _ = writeln!(
            out,
            "Queue samples {} · reservation samples {} · above reservation {}",
            data.queue_samples, data.reservation_samples, data.over_reservation
        );
        render_efficiency_lines(&mut out, data);
    } else if efficiency {
        let _ = writeln!(out, "Queue and reservation evidence unavailable");
    }
    if stats.outcomes.is_empty() {
        let _ = writeln!(out, "No outcome records");
    } else {
        for (class, count) in &stats.outcomes {
            let _ = writeln!(out, "{class} {count}");
        }
    }
    out
}

fn render_efficiency_lines(out: &mut String, data: &tinycorgi_core::store::Efficiency) {
    match (data.mean_queue_ms, data.queue_p95_ms) {
        (Some(mean), Some(p95)) => {
            let _ = writeln!(out, "Queue mean {mean:.1} ms, p95 {p95} ms");
        }
        (Some(mean), None) => {
            let _ = writeln!(out, "Queue mean {mean:.1} ms, p95 unavailable");
        }
        _ => {
            let _ = writeln!(out, "Queue timing unavailable (no recorded queue waits)");
        }
    }
    if let (Some(p50), Some(p99)) = (data.queue_p50_ms, data.queue_p99_ms) {
        let _ = writeln!(out, "Queue p50 {p50} ms, p99 {p99} ms");
    }
    for (label, value, samples) in [
        (
            "Mean absolute grant error (MiB)",
            data.mean_absolute_grant_error_mb,
            data.forecast_samples,
        ),
        (
            "Mean scope CPU (µs)",
            data.mean_cpu_usage_usec,
            data.cpu_samples,
        ),
        ("Mean workers", data.mean_workers, data.worker_samples),
    ] {
        if let Some(mean) = value {
            let _ = writeln!(out, "{label} {mean:.1} ({samples} samples)");
        } else {
            let _ = writeln!(out, "{label} unavailable");
        }
    }
    if data.forecast_samples > 0 {
        let _ = writeln!(
            out,
            "Initial grant below peak {} · above peak {} · paired {}",
            data.underestimated, data.overestimated, data.forecast_samples
        );
    }
    if let Some(locks) = data.lock_waits {
        let _ = writeln!(
            out,
            "Lock waits {locks}/{} final queue notices",
            data.queue_reason_samples
        );
    }
    if let Some(success) = data.reclaim_confirmed {
        let _ = writeln!(
            out,
            "Client reclaim confirmed {success}/{}",
            data.reclaim_samples
        );
    }
    let _ = writeln!(
        out,
        "Fail-open count unavailable (unmanaged runs bypass history)"
    );
    if let Some(ratio) = data.mean_peak_to_reserved {
        let _ = writeln!(out, "Mean peak / reserved {:.1}%", 100.0 * ratio);
    } else if data.reservation_samples == 0 {
        let _ = writeln!(
            out,
            "Reservation utilization unavailable (no paired peak/reservation samples)"
        );
    } else {
        let _ = writeln!(out, "Reservation utilization unavailable");
    }
    if data.over_reservation > 0 && data.reservation_samples > 0 {
        let percent = 100.0 * data.over_reservation as f64 / data.reservation_samples as f64;
        let _ = writeln!(out, "Over reservation {percent:.1}% of paired samples");
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use tinycorgi_core::store::{Efficiency, WorkerStats};

    fn outcomes(entries: &[(&str, i64)]) -> BTreeMap<String, i64> {
        entries
            .iter()
            .map(|(class, count)| ((*class).to_string(), *count))
            .collect()
    }

    #[test]
    fn text_reports_missing_peak_queue_and_reservation_evidence() {
        let stats = RunStats {
            runs: 2,
            passed: 1,
            measured_peaks: 0,
            duration_p50_ms: None,
            duration_p95_ms: None,
            peak_p95_mb: None,
            workers: Vec::new(),
            efficiency: Some(Efficiency {
                queue_samples: 0,
                mean_queue_ms: None,
                queue_p95_ms: None,
                reservation_samples: 0,
                mean_peak_to_reserved: None,
                over_reservation: 0,
                ..Efficiency::default()
            }),
            outcomes: outcomes(&[("Passed", 1), ("TestFailure", 1)]),
        };
        let text = render_stats_text(&stats, true, true);
        for required in [
            "Peak evidence missing for 2 run(s)",
            "Duration p50/p95 unavailable",
            "Peak memory p95 unavailable (no measured peaks)",
            "No worker comparison samples",
            "Queue timing unavailable",
            "Reservation utilization unavailable",
            "Passed 1",
            "TestFailure 1",
        ] {
            assert!(text.contains(required), "missing line {required}");
        }
    }

    #[test]
    fn text_reports_workers_queue_and_over_reservation() {
        let stats = RunStats {
            runs: 3,
            passed: 3,
            measured_peaks: 3,
            duration_p50_ms: Some(100),
            duration_p95_ms: Some(250),
            peak_p95_mb: Some(512),
            workers: vec![WorkerStats {
                runner: "cargo".to_string(),
                workers: 2,
                runs: 3,
                mean_duration_ms: 180.0,
                forecast_samples: Some(2),
                mean_absolute_grant_error_mb: Some(192.0),
            }],
            efficiency: Some(Efficiency {
                queue_samples: 2,
                mean_queue_ms: Some(10.0),
                queue_p95_ms: Some(20),
                reservation_samples: 3,
                mean_peak_to_reserved: Some(0.5),
                over_reservation: 1,
                ..Efficiency::default()
            }),
            outcomes: outcomes(&[("Passed", 3)]),
        };
        let text = render_stats_text(&stats, true, true);
        for required in [
            "Duration p50 100 ms, p95 250 ms",
            "Peak memory p95 512 MiB",
            "cargo · 2 workers · 3 runs · mean 180.0 ms",
            "Mean absolute grant error 192.0 MiB (2 samples)",
            "Queue mean 10.0 ms, p95 20 ms",
            "Mean peak / reserved 50.0%",
            "Over reservation 33.3% of paired samples",
            "Passed 3",
        ] {
            assert!(text.contains(required), "missing line {required}");
        }
    }
}
