use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use tinycorgi_core::store::HistoryStore;
use tinycorgi_protocol::LeaseId;

#[derive(Debug, Args)]
pub struct ExplainArgs {
    /// Lease identifier of a finished managed job.
    job_id: LeaseId,
    /// Print the stored diagnosis as JSON.
    #[arg(long)]
    json: bool,
    /// Override the history path (defaults to `$TINYCORGI_DB` or the user state directory).
    #[arg(long)]
    db: Option<PathBuf>,
}

pub fn execute(args: ExplainArgs) -> anyhow::Result<i32> {
    let path = args.db.unwrap_or_else(HistoryStore::default_db_path);
    let store = HistoryStore::open_read_only(&path)
        .with_context(|| format!("open diagnosis history {}", path.display()))?;
    let diagnosis = store
        .get_diagnosis(args.job_id.as_str())?
        .with_context(|| format!("no diagnosis recorded for {}", args.job_id))?;
    let mut out = io::stdout().lock();
    if args.json {
        serde_json::to_writer_pretty(&mut out, &diagnosis)?;
        writeln!(out)?;
    } else {
        writeln!(
            out,
            "{} {}",
            diagnosis.job_id,
            diagnosis.classification.as_str()
        )?;
        for evidence in &diagnosis.evidence {
            writeln!(out, "  {}", serde_json::to_string(evidence)?)?;
        }
        writeln!(out, "{}", diagnosis.recommended_action.message)?;
    }
    Ok(0)
}
