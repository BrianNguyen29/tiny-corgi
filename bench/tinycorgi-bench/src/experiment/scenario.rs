use std::ffi::OsStr;
use std::net::TcpListener;
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};

use super::{ExperimentMode, FIXTURE_ENV};
use crate::{WorkloadId, WorkloadJobSpec, exercise_worker_memory_and_cpu};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(super) struct Fixture {
    base_mb: u64,
    per_worker_mb: u64,
    peak_ms: u64,
    peak_mb: u64,
    peak_per_worker_mb: u64,
    hold_ms: u64,
    work_batches: u64,
    port: Option<u16>,
}

impl Fixture {
    fn scaled(self, mode: ExperimentMode, time_divisor: u64) -> Self {
        if mode == ExperimentMode::Smoke {
            return Self {
                base_mb: self.base_mb.div_ceil(64),
                per_worker_mb: self.per_worker_mb.div_ceil(64),
                peak_ms: self.peak_ms / 20,
                peak_mb: self.peak_mb.div_ceil(64),
                peak_per_worker_mb: self.peak_per_worker_mb.div_ceil(64),
                hold_ms: self.hold_ms / 20,
                work_batches: self.work_batches.div_ceil(64),
                port: None,
            };
        }
        let div = time_divisor.max(1);
        if div == 1 {
            return self;
        }
        Self {
            // Keep 100% 1:1 memory allocation so RAM contention and OOM limits remain faithful.
            base_mb: self.base_mb,
            per_worker_mb: self.per_worker_mb,
            peak_ms: self.peak_ms / div,
            peak_mb: self.peak_mb,
            peak_per_worker_mb: self.peak_per_worker_mb,
            hold_ms: self.hold_ms / div,
            work_batches: if self.work_batches > 0 {
                (self.work_batches / div).max(1)
            } else {
                0
            },
            port: self.port,
        }
    }

    pub(super) fn configure(self, cmd: &mut tokio::process::Command) -> anyhow::Result<()> {
        cmd.env(FIXTURE_ENV, serde_json::to_string(&self)?);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ScheduledJob {
    pub id: &'static str,
    pub release_ms: u64,
    pub fixture: Fixture,
    pub workload: Option<WorkloadJobSpec>,
    pub lock: Option<&'static str>,
}

impl ScheduledJob {
    const fn runner(
        id: &'static str,
        release_ms: u64,
        workload: WorkloadJobSpec,
        fixture: Fixture,
    ) -> Self {
        Self {
            id,
            release_ms,
            fixture,
            workload: Some(workload),
            lock: None,
        }
    }

    #[cfg(test)]
    pub(super) fn is_interactive(self) -> bool {
        self.workload.is_some_and(|work| work.interactive)
    }
}

#[cfg(test)]
pub(super) fn jobs(
    workload: WorkloadId,
    mode: ExperimentMode,
    block: usize,
    cores: u32,
) -> Vec<ScheduledJob> {
    jobs_with_time_divisor(workload, mode, block, cores, 1)
}

pub(super) fn jobs_with_time_divisor(
    workload: WorkloadId,
    mode: ExperimentMode,
    block: usize,
    cores: u32,
    time_divisor: u64,
) -> Vec<ScheduledJob> {
    let mut jobs = match workload {
        WorkloadId::W1Light => delayed_peaks(block),
        WorkloadId::W2HeavyBurst => solo_then_burst(),
        WorkloadId::W3MixedPriority => external_pressure(),
    };
    let div = if mode == ExperimentMode::Smoke {
        20
    } else {
        time_divisor.max(1)
    };
    let first_release = jobs
        .iter()
        .map(|job| job.release_ms)
        .min()
        .unwrap_or_default();
    for job in &mut jobs {
        job.release_ms = (job.release_ms - first_release) / div;
        if let Some(ref mut work) = job.workload {
            work.default_workers = cores;
        }
        job.fixture = job.fixture.scaled(mode, time_divisor);
    }
    jobs.sort_by_key(|job| job.release_ms);
    jobs
}

const fn fixture(base_mb: u64, per_worker_mb: u64, hold_ms: u64, work_batches: u64) -> Fixture {
    Fixture {
        base_mb,
        per_worker_mb,
        peak_ms: 0,
        peak_mb: 0,
        peak_per_worker_mb: 0,
        hold_ms,
        work_batches,
        port: None,
    }
}

const fn normal(runner: &'static str, tag: &'static str, session: &'static str) -> WorkloadJobSpec {
    WorkloadJobSpec::heavy(runner, tag, 0, 0, 0, session)
}

const fn interactive(
    runner: &'static str,
    tag: &'static str,
    session: &'static str,
) -> WorkloadJobSpec {
    WorkloadJobSpec {
        interactive: true,
        ..normal(runner, tag, session)
    }
}

const fn background(
    runner: &'static str,
    tag: &'static str,
    session: &'static str,
) -> WorkloadJobSpec {
    WorkloadJobSpec {
        background: true,
        ..normal(runner, tag, session)
    }
}

fn delayed_peaks(block: usize) -> Vec<ScheduledJob> {
    let offset = |index: usize| ((block % 51 * 7 + index * 11) % 51) as u64 * 100;
    vec![
        ScheduledJob::runner(
            "linker",
            offset(0),
            normal("cargo", "g0_w1_linker", "rust"),
            Fixture {
                peak_ms: 18_000,
                peak_mb: 3_800,
                ..fixture(128, 96, 25_000, 80_000)
            },
        ),
        ScheduledJob::runner(
            "pytest",
            offset(1),
            normal("pytest", "g0_w1_python", "python"),
            fixture(64, 450, 27_000, 130_000),
        ),
        ScheduledJob::runner(
            "vitest",
            offset(2),
            normal("vitest", "g0_w1_web", "web"),
            Fixture {
                peak_ms: 10_000,
                peak_per_worker_mb: 800,
                ..fixture(64, 16, 26_000, 130_000)
            },
        ),
        ScheduledJob {
            lock: Some("host:port:5432"),
            ..ScheduledJob::runner(
                "integration-db",
                offset(3),
                normal("cargo", "g0_w1_db", "db"),
                Fixture {
                    port: Some(5432),
                    ..fixture(1_800, 0, 28_000, 50_000)
                },
            )
        },
    ]
}

fn solo_then_burst() -> Vec<ScheduledJob> {
    let mut jobs: Vec<_> = (0..15)
        .map(|index| {
            ScheduledJob::runner(
                "interactive-test",
                index * 20_000,
                interactive("cargo", "g0_w2_interactive", "interactive"),
                fixture(64, 96, 0, 280_000),
            )
        })
        .collect();
    for (id, runner) in [
        ("background-rust", "cargo"),
        ("background-python", "pytest"),
        ("background-web", "vitest"),
    ] {
        jobs.push(ScheduledJob::runner(
            id,
            120_000,
            background(runner, "g0_w2_full", id),
            fixture(256, 240, 0, 12_000_000),
        ));
    }
    jobs
}

fn external_pressure() -> Vec<ScheduledJob> {
    vec![
        ScheduledJob::runner(
            "background-rust",
            0,
            background("cargo", "g0_w3_rust", "rust"),
            fixture(384, 256, 20_000, 500_000),
        ),
        ScheduledJob::runner(
            "background-python",
            0,
            background("pytest", "g0_w3_python", "python"),
            fixture(384, 220, 20_000, 500_000),
        ),
        ScheduledJob {
            id: "external-allocator",
            release_ms: 5_000,
            fixture: fixture(4_096, 0, 20_000, 0),
            workload: None,
            lock: None,
        },
        ScheduledJob::runner(
            "interactive-during-spike",
            8_000,
            interactive("cargo", "g0_w3_interactive", "interactive"),
            fixture(64, 128, 0, 220_000),
        ),
    ]
}

pub(crate) fn run_fixture(raw: &OsStr, workers: u32) -> anyhow::Result<()> {
    let fixture: Fixture = serde_json::from_str(raw.to_str().context("non-UTF8 fixture")?)?;
    let start = Instant::now();
    let _listener = fixture
        .port
        .map(|port| TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)))
        .transpose()
        .context("fixture database could not bind its loopback port")?;
    let base = allocate(fixture.base_mb + fixture.per_worker_mb * u64::from(workers))?;
    std::thread::scope(|scope| -> anyhow::Result<()> {
        if fixture.work_batches > 0 {
            let batches = fixture.work_batches.div_ceil(u64::from(workers));
            for _ in 0..workers {
                scope.spawn(move || exercise_worker_memory_and_cpu(0, batches));
            }
        }
        let peak_mb = fixture.peak_mb + fixture.peak_per_worker_mb * u64::from(workers.min(4));
        if peak_mb > 0 {
            std::thread::sleep(
                Duration::from_millis(fixture.peak_ms).saturating_sub(start.elapsed()),
            );
        }
        let peak = allocate(peak_mb)?;
        std::thread::sleep(Duration::from_millis(fixture.hold_ms).saturating_sub(start.elapsed()));
        std::hint::black_box(&peak);
        Ok(())
    })?;
    std::hint::black_box(&base);
    Ok(())
}

fn allocate(megabytes: u64) -> anyhow::Result<Vec<u8>> {
    let bytes = usize::try_from(megabytes)?
        .checked_mul(1024 * 1024)
        .context("fixture allocation overflow")?;
    let mut allocation = Vec::new();
    allocation
        .try_reserve_exact(bytes)
        .context("fixture allocation failed")?;
    allocation.resize(bytes, 0u8);
    for page in allocation.iter_mut().step_by(4096) {
        *page = 0xA5;
    }
    Ok(allocation)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_preserves_release_phases_and_delayed_memory() {
        let w1 = jobs(WorkloadId::W1Light, ExperimentMode::Reference, 0, 8);
        assert_eq!(w1.len(), 4);
        assert!(
            w1.iter()
                .any(|job| job.fixture.peak_ms == 18_000 && job.fixture.peak_mb == 3_800)
        );
        let w2 = jobs(WorkloadId::W2HeavyBurst, ExperimentMode::Reference, 0, 8);
        assert_eq!(w2.iter().filter(|job| job.release_ms < 120_000).count(), 6);
        assert_eq!(
            w2.iter()
                .filter(|job| job.release_ms == 120_000 && !job.is_interactive())
                .count(),
            3
        );
        assert_eq!(
            w2.last().expect("last interactive release").release_ms,
            280_000
        );
        let w3 = jobs(WorkloadId::W3MixedPriority, ExperimentMode::Reference, 0, 8);
        assert!(
            w3.iter()
                .any(|job| job.workload.is_none() && job.fixture.base_mb == 4_096)
        );
    }

    #[test]
    fn time_divisor_keeps_memory_allocations_one_to_one() {
        let full = jobs_with_time_divisor(WorkloadId::W1Light, ExperimentMode::Reference, 1, 4, 1);
        let fast = jobs_with_time_divisor(WorkloadId::W1Light, ExperimentMode::Reference, 1, 4, 5);
        assert_eq!(full.len(), fast.len());
        for (a, b) in full.iter().zip(fast.iter()) {
            assert_eq!(a.fixture.base_mb, b.fixture.base_mb);
            assert_eq!(a.fixture.peak_mb, b.fixture.peak_mb);
            assert_eq!(a.fixture.per_worker_mb, b.fixture.per_worker_mb);
            assert_eq!(a.fixture.peak_per_worker_mb, b.fixture.peak_per_worker_mb);
        }
    }
}
