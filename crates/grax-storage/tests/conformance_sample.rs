//! Samples made from a real database are coherent and carry the thresholds the database has;
//! samples without an engine come from a governor clone. Resident size never affects the
//! classification.
#![cfg(unix)]

use grax_core::MemoryOwner;
use grax_storage::{
    assess, resident_size, AssessOptions, Availability, CommitEffects, ConformanceSample, Database,
    EffectsSink, EngineAbsence, EngineObservation, MemoryConfig, PressureState, PressureThresholds,
    StorageError, Verdict, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;

const MIB: usize = 1 << 20;

struct Sink;
impl EffectsSink for Sink {
    fn consume(&self, _effects: CommitEffects) {}
}

fn create(path: &std::path::Path, thresholds: PressureThresholds) -> Database {
    let memory = MemoryConfig {
        total_ceiling: 64 * MIB,
        store_cache: 16 * MIB,
        thresholds,
        ..MemoryConfig::default()
    };
    let limits = WriteLimits {
        max_write_bytes: (8 * MIB) as u64,
        ..WriteLimits::default()
    };
    Database::create_with_config(path, limits, memory, Box::new(Sink)).unwrap()
}

fn resident(bytes: u64) -> Result<Availability<u64>, StorageError> {
    Ok(Availability::Available(bytes))
}

#[test]
fn a_sample_keeps_its_accounting_pressure_thresholds_and_resident_reading() {
    let mut target = TemporaryDatabaseTarget::reserve("conformance-quiet").unwrap();
    let thresholds = PressureThresholds::default();
    let db = create(target.path(), thresholds);
    let sample = db.conformance_sample("quiet", resident(300 * MIB as u64));
    assert_eq!(sample.label(), "quiet");
    assert_eq!(sample.thresholds(), Some(&thresholds));
    assert_eq!(sample.governor().ceiling, 64 * MIB);
    assert_eq!(sample.governor().in_use, db.governor().in_use());
    assert!(matches!(
        sample.resident(),
        Ok(Availability::Available(bytes)) if *bytes == 300 * MIB as u64
    ));
    match sample.engine() {
        EngineObservation::Live {
            accounting,
            pressure,
        } => {
            // The governor figures are the accounting's own, and the pressure is classified
            // from that accounting.
            assert_eq!(accounting.governor_ceiling, sample.governor().ceiling);
            assert_eq!(accounting.governor_in_use, sample.governor().in_use);
            assert_eq!(pressure.state, PressureState::Normal);
            assert_eq!(pressure, &db.memory_pressure().unwrap());
        }
        other => panic!("expected a live observation, got {other:?}"),
    }
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn a_lowered_threshold_is_carried_and_its_signal_is_in_the_sample() {
    let mut target = TemporaryDatabaseTarget::reserve("conformance-threshold").unwrap();
    let thresholds = PressureThresholds {
        governed_percent: 1,
        ..PressureThresholds::default()
    };
    let db = create(target.path(), thresholds);
    let sample = db.conformance_sample("lowered", resident(1));
    assert_eq!(sample.thresholds(), Some(&thresholds));
    match sample.engine() {
        EngineObservation::Live { pressure, .. } => {
            assert_eq!(pressure.state, PressureState::Pressure);
            assert_eq!(pressure.signals.len(), 1, "{pressure:?}");
            assert_eq!(pressure.signals[0].threshold_percent, 1);
        }
        other => panic!("expected a live observation, got {other:?}"),
    }
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn resident_size_never_changes_the_classification() {
    let mut target = TemporaryDatabaseTarget::reserve("conformance-resident").unwrap();
    let db = create(target.path(), PressureThresholds::default());
    let before = db.memory_pressure().unwrap();
    let _ = db.conformance_sample("huge", resident(u64::MAX));
    let _ = resident_size();
    assert_eq!(db.memory_pressure().unwrap(), before);
    drop(db);
    target.cleanup().unwrap();
}

/// A fresh database and a clone of its governor.
fn with_governor(name: &str) -> (TemporaryDatabaseTarget, Database, grax_core::MemoryGovernor) {
    let target = TemporaryDatabaseTarget::reserve(name).unwrap();
    let db = create(target.path(), PressureThresholds::default());
    let governor = db.governor().clone();
    (target, db, governor)
}

#[test]
fn a_sample_after_a_completed_close_is_closed() {
    let (mut target, db, governor) = with_governor("conformance-closed");
    let held = governor.try_reserve(MemoryOwner::Query, MIB).unwrap();
    db.close().unwrap_or_else(|_| panic!("close refused"));
    let closed = ConformanceSample::without_engine(
        "closed",
        EngineAbsence::Closed,
        &governor,
        resident(MIB as u64),
    );
    assert!(matches!(closed.engine(), EngineObservation::Closed));
    assert_eq!(
        closed.governor().in_use,
        MIB,
        "the fixed reservations were released; only the held one remains"
    );
    drop(held);
    assert_eq!(governor.in_use(), 0);
    target.cleanup().unwrap();
}

#[test]
fn the_resident_source_matches_the_platform() {
    match resident_size() {
        #[cfg(target_os = "linux")]
        Ok(Availability::Available(bytes)) => assert!(bytes > 0),
        #[cfg(not(target_os = "linux"))]
        Ok(Availability::NotExposed(reason)) => {
            assert_eq!(reason, "no safe resident-size source on this platform");
        }
        other => panic!("unexpected on this platform: {other:?}"),
    }
}

fn options(baseline: u64, require_resident: bool) -> AssessOptions {
    AssessOptions {
        baseline_resident: resident(baseline),
        require_resident,
    }
}

#[test]
fn a_real_samples_assess_to_conforms_and_to_drift_above_the_ceiling() {
    let mut target = TemporaryDatabaseTarget::reserve("conformance-assess").unwrap();
    let db = create(target.path(), PressureThresholds::default());
    let small = db.conformance_sample("small", resident(10 * MIB as u64));
    let report = assess(&options(5 * MIB as u64, true), &[small]);
    assert_eq!(report.verdict, Verdict::Conforms, "{report:?}");

    // The ceiling is 64 MiB: a reading above it is reported, with nothing else wrong.
    let large = db.conformance_sample("large", resident(100 * MIB as u64));
    let report = assess(&options(5 * MIB as u64, true), &[large]);
    assert_eq!(report.verdict, Verdict::Drift, "{report:?}");
    assert!(report.findings.is_empty(), "{:?}", report.findings);
    drop(db);
    target.cleanup().unwrap();
}
