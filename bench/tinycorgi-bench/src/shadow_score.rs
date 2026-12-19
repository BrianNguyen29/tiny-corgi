//! Offline scorer for shadow-probe traces and existing scheduler traces.
//!
//! The command is read-only: it never calls `decide` on live state, requests a lease, or writes
//! the trace file. Hypothetical shadow-probe grants are reported as accounting only and are never
//! converted into measured benefit.

use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, ensure};
use clap::{Args, ValueEnum};
use tinycorgi_core::shadow_trace::{
    ShadowScoreReport, ShadowScoreStatus, ShadowTraceSource, score_scheduler_trace,
    score_shadow_trace,
};

/// Input schema selected by `--format`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum TraceFormat {
    /// Dedicated shadow-probe trace schema (`shadow_trace` v1).
    Shadow,
    /// Existing `scheduler_trace` v1 snapshots replayed read-only.
    Scheduler,
}

/// Provenance label required for existing scheduler traces, which have no source field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum SourceArg {
    /// Synthetic or hand-authored trace.
    Synthetic,
    /// Trace derived from a recorded scheduler run.
    Real,
}

impl From<SourceArg> for ShadowTraceSource {
    fn from(value: SourceArg) -> Self {
        match value {
            SourceArg::Synthetic => Self::Synthetic,
            SourceArg::Real => Self::Real,
        }
    }
}

/// CLI options for `tinycorgi-bench shadow-score`.
#[derive(Debug, Args)]
pub(crate) struct ShadowScoreArgs {
    /// JSONL trace read read-only.
    trace: PathBuf,
    /// Input trace schema.
    #[arg(long, value_enum, default_value_t = TraceFormat::Shadow)]
    format: TraceFormat,
    /// Provenance label for `--format scheduler`; shadow traces declare it in their header.
    #[arg(long, value_enum)]
    source: Option<SourceArg>,
    /// Optional path to write the JSON score report.
    #[arg(long)]
    json_out: Option<PathBuf>,
}

pub(crate) fn run(args: &ShadowScoreArgs) -> ExitCode {
    let report = match score_file(args) {
        Ok(report) => report,
        Err(error) => {
            eprintln!("[tinycorgi-bench] error: {error:#}");
            return ExitCode::from(2);
        }
    };
    let json = match serde_json::to_string_pretty(&report) {
        Ok(json) => json,
        Err(error) => {
            eprintln!("[tinycorgi-bench] error: serialize shadow score: {error}");
            return ExitCode::from(2);
        }
    };
    if let Some(path) = &args.json_out
        && let Err(error) = write_report(path, &json)
    {
        eprintln!("[tinycorgi-bench] error: {error:#}");
        return ExitCode::from(2);
    }
    println!("{json}");
    if report.status == ShadowScoreStatus::Complete {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(3)
    }
}

fn score_file(args: &ShadowScoreArgs) -> anyhow::Result<ShadowScoreReport> {
    let file =
        File::open(&args.trace).with_context(|| format!("open trace {}", args.trace.display()))?;
    let reader = BufReader::new(file);
    let report = match args.format {
        TraceFormat::Shadow => {
            ensure!(
                args.source.is_none(),
                "--source is only valid with --format scheduler; shadow traces declare source"
            );
            score_shadow_trace(reader)?
        }
        TraceFormat::Scheduler => {
            let source = args
                .source
                .context("--source is required with --format scheduler")?;
            score_scheduler_trace(reader, source.into())?
        }
    };
    Ok(report)
}

fn write_report(path: &Path, json: &str) -> anyhow::Result<()> {
    std::fs::write(path, format!("{json}\n"))
        .with_context(|| format!("write shadow score report {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinycorgi_core::scheduler_trace::{
        SCHEMA_VERSION as SCHEDULER_TRACE_SCHEMA_VERSION, TraceHeader,
        TraceRecord as SchedulerTraceRecord,
    };
    use tinycorgi_core::shadow_trace::{
        SHADOW_TRACE_SCHEMA_VERSION, ShadowTraceHeader, ShadowTraceRecord,
    };
    use tinycorgi_protocol::HostConfig;

    fn write_trace(dir: &tempfile::TempDir, name: &str, lines: &[String]) -> PathBuf {
        let path = dir.path().join(name);
        std::fs::write(&path, format!("{}\n", lines.join("\n"))).expect("write trace");
        path
    }

    fn shadow_empty_trace(truncated: bool) -> String {
        let header = ShadowTraceRecord::Header(Box::new(ShadowTraceHeader {
            schema_version: SHADOW_TRACE_SCHEMA_VERSION,
            source: ShadowTraceSource::Synthetic,
            config: HostConfig::default(),
            description: None,
        }));
        let footer = if truncated {
            ShadowTraceRecord::Truncated {
                steps: 0,
                actual_outcomes: 0,
            }
        } else {
            ShadowTraceRecord::End {
                steps: 0,
                actual_outcomes: 0,
            }
        };
        format!(
            "{}\n{}",
            serde_json::to_string(&header).expect("serialize header"),
            serde_json::to_string(&footer).expect("serialize footer")
        )
    }

    fn scheduler_empty_trace() -> String {
        let header = SchedulerTraceRecord::Header(Box::new(TraceHeader {
            schema_version: SCHEDULER_TRACE_SCHEMA_VERSION,
            config: HostConfig::default(),
        }));
        let footer = SchedulerTraceRecord::End { steps: 0 };
        format!(
            "{}\n{}",
            serde_json::to_string(&header).expect("serialize header"),
            serde_json::to_string(&footer).expect("serialize footer")
        )
    }

    #[test]
    fn shadow_format_scores_complete_and_incomplete_read_only() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let complete_path =
            write_trace(&dir, "complete.shadow.jsonl", &[shadow_empty_trace(false)]);
        let args = ShadowScoreArgs {
            trace: complete_path.clone(),
            format: TraceFormat::Shadow,
            source: None,
            json_out: None,
        };
        let report = score_file(&args)?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        assert_eq!(report.source, ShadowTraceSource::Synthetic);
        assert!(!report.measured_benefit);
        let repeated = score_file(&args)?;
        assert_eq!(report, repeated);
        let original = std::fs::read_to_string(&complete_path)?;
        assert!(original.contains("\"record\":\"header\""));

        let truncated_path =
            write_trace(&dir, "truncated.shadow.jsonl", &[shadow_empty_trace(true)]);
        let report = score_file(&ShadowScoreArgs {
            trace: truncated_path,
            format: TraceFormat::Shadow,
            source: None,
            json_out: None,
        })?;
        assert_eq!(report.status, ShadowScoreStatus::Incomplete);
        assert!(report.trace.is_none());
        Ok(())
    }

    #[test]
    fn scheduler_format_requires_explicit_source_and_never_claims_benefit() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = write_trace(&dir, "empty.scheduler.jsonl", &[scheduler_empty_trace()]);
        let missing_source = ShadowScoreArgs {
            trace: path.clone(),
            format: TraceFormat::Scheduler,
            source: None,
            json_out: None,
        };
        let error = score_file(&missing_source).expect_err("source is required");
        assert!(error.to_string().contains("--source is required"));

        let report = score_file(&ShadowScoreArgs {
            trace: path.clone(),
            format: TraceFormat::Scheduler,
            source: Some(SourceArg::Real),
            json_out: None,
        })?;
        assert_eq!(report.status, ShadowScoreStatus::Complete);
        assert_eq!(report.source, ShadowTraceSource::Real);
        assert!(report.evidence.is_some());
        assert!(!report.measured_benefit);

        let source_with_shadow_format = ShadowScoreArgs {
            trace: write_trace(&dir, "empty.shadow.jsonl", &[shadow_empty_trace(false)]),
            format: TraceFormat::Shadow,
            source: Some(SourceArg::Synthetic),
            json_out: None,
        };
        let error = score_file(&source_with_shadow_format).expect_err("source is header owned");
        assert!(error.to_string().contains("--source is only valid"));
        Ok(())
    }
}
