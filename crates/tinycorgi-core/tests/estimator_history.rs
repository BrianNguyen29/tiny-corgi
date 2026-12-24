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

#[test]
#[allow(clippy::too_many_lines)]
fn censored_observations_stay_out_of_calibration_after_reopen() {
    let tmp = TempDir::new().expect("tempdir");
    let db_path = tmp.path().join("state.db");
    let fp = Fingerprint {
        repo_id: "repo_censored_history".to_string(),
        runner: "cargo".to_string(),
        subcommand: "test".to_string(),
        normalized_target: "unit".to_string(),
    };
    let other_fp = Fingerprint {
        normalized_target: "censored-only".to_string(),
        ..fp.clone()
    };
    let context =
        ObservationContext::bounded(Some("cargo"), Some("unit-tests"), Some("warm"), Some(8));

    let mut store = HistoryStore::open_or_recover(&db_path)
        .expect("open history store")
        .store;
    let mut timestamp = 1_800_000_000_i64;
    let mut record = |lease_id: &str,
                      fingerprint: &Fingerprint,
                      outcome_class: OutcomeClass,
                      peak_mb: u64,
                      memory_capped: bool| {
        timestamp += 1;
        store
            .record_run_with_observation(
                &RecordedRun {
                    lease_id,
                    fingerprint,
                    session_id: "s_censored",
                    allocated_workers: 4,
                    peak_mb,
                    duration_ms: 100,
                    outcome_class,
                    diagnosis: None,
                    recorded_at_unix_s: timestamp,
                },
                &RecordedObservation {
                    context: &context,
                    memory_capped,
                },
            )
            .expect("record observation");
    };

    for index in 0..3 {
        record(
            &format!("clean_{index}"),
            &fp,
            OutcomeClass::Passed,
            800,
            false,
        );
    }
    record("capped", &fp, OutcomeClass::Passed, 9_000, true);
    record("oom", &fp, OutcomeClass::OomKilledUnknown, 12_000, false);
    record(
        "pressure",
        &fp,
        OutcomeClass::OomKilledEnvironmentalPressure,
        15_000,
        false,
    );
    record("missing", &fp, OutcomeClass::Passed, 0, false);
    record("failed", &fp, OutcomeClass::TestFailure, 20_000, false);
    record("other_capped", &other_fp, OutcomeClass::Passed, 5_000, true);
    record(
        "other_oom",
        &other_fp,
        OutcomeClass::OomKilledUnknown,
        6_000,
        false,
    );
    drop(store);

    let store = HistoryStore::open_or_recover(&db_path)
        .expect("reopen history store")
        .store;
    let samples = store
        .load_samples_for_fingerprint(&fp, 100)
        .expect("load calibratable samples");
    assert_eq!(samples.len(), 3);
    assert!(
        samples
            .iter()
            .all(|sample| sample.peak_mb == 800 && sample.status == ObservationStatus::Success)
    );
    let preloaded = store.load_all_recent_samples(100).expect("preload history");
    assert_eq!(preloaded[&fp].len(), 3);
    assert!(!preloaded.contains_key(&other_fp));

    let observations = store
        .load_observations_for_fingerprint(&fp, 100)
        .expect("load all observations");
    assert_eq!(
        observations
            .iter()
            .map(|sample| sample.status)
            .collect::<Vec<_>>(),
        vec![
            ObservationStatus::Success,
            ObservationStatus::Success,
            ObservationStatus::Success,
            ObservationStatus::MemoryCapped,
            ObservationStatus::Oom,
            ObservationStatus::PressureFailure,
            ObservationStatus::MissingPeak,
            ObservationStatus::Failed,
        ]
    );
    assert_eq!(observations[3].context, context);

    let bound = historical_bound_at(&observations, 4).expect("exact workers bound");
    assert_eq!(bound.peak_mb, 800);
    assert_eq!(bound.sample_count, 3);
    assert_eq!(bound.kind, BoundKind::EmpiricalHistory);
    assert_eq!(historical_p90_at(&observations, 4), Some((800, 3)));
    let clean_model = MemoryModel::from_history_or_prior("cargo", &samples, None, 8, 2048);
    let mixed_model = MemoryModel::from_history_or_prior("cargo", &observations, None, 8, 2048);
    assert_eq!(mixed_model, clean_model);
    assert_eq!(mixed_model.sample_count, 3);
    assert_eq!(
        mixed_model.calibrated_reservation_for(&observations, 4),
        clean_model.calibrated_reservation_for(&samples, 4)
    );

    let censored = store
        .load_observations_for_fingerprint(&other_fp, 100)
        .expect("load censored-only observations");
    assert_eq!(
        censored
            .iter()
            .map(|sample| sample.status)
            .collect::<Vec<_>>(),
        vec![ObservationStatus::MemoryCapped, ObservationStatus::Oom]
    );
    assert_eq!(
        store
            .load_samples_for_fingerprint(&other_fp, 100)
            .expect("censored-only calibratable samples")
            .len(),
        0
    );
    assert_eq!(historical_bound_at(&censored, 4), None);
    let prior = MemoryModel::from_history_or_prior("cargo", &[], None, 8, 2048);
    let fallback = MemoryModel::from_history_or_prior("cargo", &censored, None, 8, 2048);
    assert_eq!(fallback, prior);
    assert!(fallback.is_cold_start);
}
