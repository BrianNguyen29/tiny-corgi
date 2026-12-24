//! Records prospective, same-context reservation comparisons for a controlled Linux campaign.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::Context;
use serde::Serialize;
use tinycorgi_protocol::{Fingerprint, LeaseId, OutcomeClass};
use tokio::{sync::mpsc, task::JoinHandle};

const MAX_RECORDS: usize = 10_000;
// The one-sided split conformal rank at 95% with 24 samples is 24.
const CALIBRATION_COUNT: usize = 24;

#[derive(Clone, Hash, Eq, PartialEq, Serialize)]
struct ContextKey {
    fingerprint: Fingerprint,
    git_tree_hash: Option<String>,
    workers: u32,
}

#[derive(Serialize)]
pub(super) struct ShadowGrant {
    context: ContextKey,
    grant_ms: u64,
    reservation_mb: u64,
    memory_high_mb: Option<u64>,
    calibration_count: usize,
    candidate_mb: Option<u64>,
}

#[derive(Default)]
struct Calibration {
    count: usize,
    max_mb: u64,
}

#[derive(Serialize)]
#[serde(tag = "record", rename_all = "snake_case")]
enum Record {
    Header {
        schema_version: u32,
        profile: String,
        calibration_target: usize,
        peak_source: &'static str,
    },
    Job {
        lease_id: LeaseId,
        grant: Box<ShadowGrant>,
        outcome: String,
        kernel_peak_mb: Option<u64>,
        eligible_peak_mb: Option<u64>,
        reason: Option<&'static str>,
    },
    End {
        records: usize,
        truncated: bool,
    },
}

pub(super) struct ReservationShadow {
    calibration: HashMap<ContextKey, Calibration>,
    sender: mpsc::Sender<Record>,
    writer: JoinHandle<anyhow::Result<()>>,
    records: usize,
    truncated: bool,
}

impl ReservationShadow {
    pub(super) fn start(path: &Path, profile: String) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !profile.is_empty()
                && profile.len() <= 128
                && profile
                    .bytes()
                    .all(|byte| { byte.is_ascii_alphanumeric() || b"._-".contains(&byte) }),
            "reservation shadow profile must be a 1–128 character cache/toolchain label"
        );
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(path)
            .with_context(|| format!("create reservation shadow {}", path.display()))?;
        let (sender, receiver) = mpsc::channel(64);
        let writer = tokio::task::spawn_blocking(move || write_log(file, profile, receiver));
        Ok(Self {
            calibration: HashMap::new(),
            sender,
            writer,
            records: 0,
            truncated: false,
        })
    }

    pub(super) fn grant(
        &self,
        fingerprint: &Fingerprint,
        git_tree_hash: Option<String>,
        workers: u32,
        grant_ms: u64,
        reservation_mb: u64,
        memory_high_mb: Option<u64>,
    ) -> Option<ShadowGrant> {
        if self.truncated {
            return None;
        }
        let context = ContextKey {
            fingerprint: fingerprint.clone(),
            git_tree_hash: git_tree_hash.filter(|hash| {
                matches!(hash.len(), 40 | 64) && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
            }),
            workers,
        };
        let calibration = self.calibration.get(&context);
        Some(ShadowGrant {
            context,
            grant_ms,
            reservation_mb,
            memory_high_mb,
            calibration_count: calibration.map_or(0, |pool| pool.count),
            candidate_mb: calibration
                .filter(|pool| pool.count == CALIBRATION_COUNT)
                .map(|pool| pool.max_mb),
        })
    }

    pub(super) fn complete(
        &mut self,
        lease_id: LeaseId,
        grant: ShadowGrant,
        outcome: Option<OutcomeClass>,
        kernel_peak_mb: Option<u64>,
        locally_throttled: bool,
    ) {
        if self.truncated {
            return;
        }
        let reason = if outcome != Some(OutcomeClass::Passed) {
            Some("unsuccessful_or_missing_report")
        } else if grant.context.git_tree_hash.is_none() {
            Some("missing_build_identity")
        } else if kernel_peak_mb.is_none_or(|peak| peak == 0) {
            Some("missing_kernel_peak")
        } else if locally_throttled
            || grant
                .memory_high_mb
                .is_some_and(|high| kernel_peak_mb.is_some_and(|peak| peak >= high))
        {
            Some("local_soft_limit")
        } else {
            None
        };
        let eligible_peak_mb = kernel_peak_mb.filter(|_| reason.is_none());
        if let Some(peak) = eligible_peak_mb {
            let pool = self.calibration.entry(grant.context.clone()).or_default();
            if pool.count < CALIBRATION_COUNT {
                pool.count += 1;
                pool.max_mb = pool.max_mb.max(peak);
            }
        }
        let record = Record::Job {
            lease_id,
            grant: Box::new(grant),
            outcome: outcome.map_or_else(
                || "missing_report".to_owned(),
                |class| class.as_str().to_owned(),
            ),
            kernel_peak_mb,
            eligible_peak_mb,
            reason,
        };
        if self.records == MAX_RECORDS || self.sender.try_send(record).is_err() {
            self.truncated = true;
            self.calibration.clear();
            tracing::warn!(records = self.records, "reservation shadow log truncated");
        } else {
            self.records += 1;
        }
    }

    pub(super) async fn finish(self) {
        let _ = self
            .sender
            .send(Record::End {
                records: self.records,
                truncated: self.truncated,
            })
            .await;
        drop(self.sender);
        match self.writer.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "failed writing reservation shadow log"),
            Err(error) => tracing::warn!(%error, "reservation shadow writer stopped"),
        }
    }
}

fn write_log(
    file: File,
    profile: String,
    mut receiver: mpsc::Receiver<Record>,
) -> anyhow::Result<()> {
    let mut file = BufWriter::new(file);
    let header = Record::Header {
        schema_version: 1,
        profile,
        calibration_target: CALIBRATION_COUNT,
        peak_source: "linux_cgroup_memory.peak",
    };
    for record in std::iter::once(header).chain(std::iter::from_fn(|| receiver.blocking_recv())) {
        serde_json::to_writer(&mut file, &record)?;
        file.write_all(b"\n")?;
    }
    file.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn freezes_calibration_at_grant_and_keeps_contexts_and_censoring_separate()
    -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let log = temp.path().join("shadow.jsonl");
        let mut shadow = ReservationShadow::start(&log, "cold-rust-1.100".into())?;
        assert!(ReservationShadow::start(&log, "other".into()).is_err());
        let fp = Fingerprint {
            repo_id: "fixture".into(),
            runner: "cargo".into(),
            subcommand: "test".into(),
            normalized_target: "--no-run".into(),
        };
        let build = Some("a".repeat(40));
        for index in 0..CALIBRATION_COUNT {
            let snapshot = shadow
                .grant(&fp, build.clone(), 4, index as u64, 2944, Some(3500))
                .context("shadow grant")?;
            assert_eq!(snapshot.candidate_mb, None);
            let lease = LeaseId::try_new(format!("tc_shadow_{index}"))?;
            shadow.complete(
                lease,
                snapshot,
                Some(OutcomeClass::Passed),
                Some(1024 + index as u64),
                false,
            );
        }
        let evaluated = shadow
            .grant(&fp, build.clone(), 4, 100, 1380, Some(1656))
            .context("shadow grant")?;
        assert_eq!(evaluated.candidate_mb, Some(1047));
        let other_worker = shadow
            .grant(&fp, build, 3, 101, 1150, Some(1380))
            .context("shadow grant")?;
        assert_eq!(other_worker.candidate_mb, None);
        shadow.complete(
            LeaseId::try_new("tc_shadow_eval")?,
            evaluated,
            Some(OutcomeClass::Passed),
            Some(1656),
            true,
        );
        shadow.finish().await;
        let content = std::fs::read_to_string(&log)?;
        let rows = content
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<Vec<serde_json::Value>, _>>()?;
        assert_eq!(rows[25]["grant"]["candidate_mb"], 1047);
        assert_eq!(rows[25]["grant"]["reservation_mb"], 1380);
        assert_eq!(rows[25]["reason"], "local_soft_limit");
        assert_eq!(rows[26]["record"], "end");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(log)?.permissions().mode() & 0o077, 0);
        }
        Ok(())
    }
}
