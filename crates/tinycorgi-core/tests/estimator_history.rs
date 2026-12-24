//! Validate estimator training against persisted SQLite observations.
use tempfile::TempDir;
use tinycorgi_core::estimator::{BoundKind, MemoryModel, historical_bound_at, historical_p90_at};
use tinycorgi_core::store::{HistoryStore, RecordedObservation, RecordedRun};
use tinycorgi_protocol::{Fingerprint, ObservationContext, ObservationStatus, OutcomeClass};

#[test]
fn reloaded_sqlite_history_feeds_only_the_newest_30_valid_observations() {
    let tmp = TempDir::new().expect("tempdir");
    let db_path = tmp.path().join("state.db");
    let fp = Fingerprint {
        repo_id: "repo_estimator_reload".to_string(),
        runner: "cargo".to_string(),
        subcommand: "test".to_string(),
        normalized_target: "unit".to_string(),
    };

    let mut store = HistoryStore::open_or_recover(&db_path)
        .expect("open history store")
        .store;
    let mut timestamp = 1_800_000_000_i64;

    for (label, count, peak_mb, outcome_class) in [
        ("old", 10, 4000, OutcomeClass::Passed),
        ("failed", 5, 9000, OutcomeClass::TestFailure),
        ("zero", 5, 0, OutcomeClass::Passed),
        ("recent", 30, 800, OutcomeClass::Passed),
    ] {
        for index in 0..count {
            timestamp += 1;
            store
                .record_run(&RecordedRun {
                    lease_id: &format!("{label}_{index}"),
                    fingerprint: &fp,
                    session_id: "s_estimator_reload",
                    allocated_workers: 4,
                    peak_mb,
                    duration_ms: 100,
                    outcome_class,
                    diagnosis: None,
                    recorded_at_unix_s: timestamp,
                })
                .expect("record run");
        }
    }
    drop(store);

    // Reopening the same SQLite database models a daemon restart preloading history.
    let store = HistoryStore::open_or_recover(&db_path)
        .expect("reopen history store")
        .store;
    let preloaded = store
        .load_all_recent_samples(100)
        .expect("preload recent history");
    let samples = &preloaded[&fp];
    assert_eq!(samples.len(), 40);
    assert_eq!(samples.front().expect("oldest sample").peak_mb, 4_000);
    assert_eq!(samples.back().expect("newest sample").peak_mb, 800);

    let slice: Vec<_> = samples.iter().cloned().collect();
    assert_eq!(historical_p90_at(&slice, 4), Some((800, 30)));
    let bound = historical_bound_at(&slice, 4).expect("exact worker bucket");
    assert_eq!(bound.peak_mb, 800);
    assert_eq!(bound.sample_count, 30);
    assert_eq!(bound.kind, BoundKind::EmpiricalHistory);
    assert!(historical_bound_at(&slice, 2).is_none());

    let model = MemoryModel::from_history_or_prior("cargo", &slice, None, 8, 2048);
    assert!(!model.is_cold_start);
    assert_eq!(model.sample_count, 30);
    assert_eq!(model.bound_kind(), BoundKind::EmpiricalHistory);
    assert_eq!(model.estimate_mb(4), 1_150);
}
