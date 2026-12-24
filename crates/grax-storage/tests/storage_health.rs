//! What a store says of its own condition: the state, the engine's failure count and the recorded
//! failure behind it.

mod maintenance_support;

use std::time::Duration;

use grax_storage::{
    Database, FaultPlan, FaultSite, FaultStatusKind, MaintenancePoint, StallSignal, StorageError,
    StorageHealth, StorageHealthState,
};
use maintenance_support::{create, plant_blockers};

fn count(health: &StorageHealth) -> u64 {
    health.background_errors.expect("the engine has the figure")
}

/// The state, checked to agree with whether writes are refused.
fn state(db: &Database) -> StorageHealthState {
    let health = db.storage_health();
    let refused = health.state >= StorageHealthState::WriteUnavailable;
    assert_eq!(db.write_refusal().is_some(), refused, "{health:?}");
    assert_eq!(health.cause.is_some(), refused, "{health:?}");
    health.state
}

fn report(db: &Database, kind: FaultStatusKind, message: &str, site: FaultSite) {
    let _ = db.report_status_for_test(kind, message, site);
}

#[test]
fn the_engines_count_of_failed_jobs_rises_and_stays() {
    let plan = FaultPlan::new();
    let store = create("health-count", &plan);
    let db = store.owned.handle();
    let healthy = db.storage_health();
    assert_eq!(healthy.state, StorageHealthState::Healthy);
    assert_eq!(healthy.stall, StallSignal::Clear);
    assert_eq!(count(&healthy), 0);

    let mut blockers = plant_blockers(&store.path);
    db.flush_for_test().unwrap_err();
    let failed = count(&db.storage_health());
    assert!(failed > 0);
    blockers.remove();
    assert!(count(&db.storage_health()) >= failed);
}

#[test]
fn the_state_takes_the_most_severe_and_only_a_recorded_failure_stays() {
    use StorageHealthState as State;

    let plan = FaultPlan::new();
    let store = create("health-states", &plan);
    let db = store.owned.handle();
    assert_eq!(state(db), State::Healthy);

    // A failure of one request changes nothing.
    report(db, FaultStatusKind::Io, "IO error: x", FaultSite::Read);
    assert_eq!(state(db), State::Healthy);

    db.force_stall_signal_for_test(Some(StallSignal::Stalled));
    assert_eq!(state(db), State::Stalled);
    db.force_stall_signal_for_test(Some(StallSignal::Unknown));
    assert_eq!(state(db), State::Unknown);
    db.force_stall_signal_for_test(None);
    assert_eq!(state(db), State::Healthy);

    report(db, FaultStatusKind::Io, "IO error: x", FaultSite::Flush);
    for signal in [
        StallSignal::Stalled,
        StallSignal::Unknown,
        StallSignal::Clear,
    ] {
        db.force_stall_signal_for_test(Some(signal));
        assert_eq!(state(db), State::WriteUnavailable);
        assert_eq!(db.storage_health().stall, signal);
    }
    assert!(matches!(
        db.storage_health().cause,
        Some(StorageError::BackgroundFailure("flush"))
    ));

    report(
        db,
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    assert_eq!(state(db), State::Failed);
    for signal in [StallSignal::Stalled, StallSignal::Unknown] {
        db.force_stall_signal_for_test(Some(signal));
        assert_eq!(state(db), State::Failed);
        assert_eq!(db.storage_health().stall, signal);
    }
    db.force_stall_signal_for_test(None);
    // A later failure of one request takes nothing back.
    report(db, FaultStatusKind::Io, "IO error: x", FaultSite::Read);
    assert_eq!(state(db), State::Failed);
    assert!(matches!(
        db.storage_health().cause,
        Some(StorageError::Corrupt(_))
    ));
}

#[test]
fn a_full_device_leaves_writes_unavailable() {
    let store = create("health-no-space", &FaultPlan::new());
    let db = store.owned.handle();
    report(
        db,
        FaultStatusKind::Io,
        "IO error: No space left on device",
        FaultSite::Flush,
    );
    assert_eq!(state(db), StorageHealthState::WriteUnavailable);
    assert!(matches!(
        db.storage_health().cause,
        Some(StorageError::NoSpace)
    ));
}

/// A health read that waited for the write lane would not return while this test holds it.
#[test]
fn the_read_returns_while_a_writer_or_maintenance_holds_the_lane() {
    let plan = FaultPlan::new();
    let store = create("health-lane", &plan);
    let db = store.owned.handle();

    let writer = db.begin_write().unwrap();
    assert!(db.write_lane_held());
    assert_eq!(db.storage_health().state, StorageHealthState::Healthy);
    drop(writer);

    std::thread::scope(|scope| {
        let hold = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
        let run = scope.spawn(|| db.maintain().unwrap());
        assert!(hold.wait_until_paused(Duration::from_secs(10)));
        assert!(db.write_lane_held());
        assert_eq!(db.storage_health().state, StorageHealthState::Healthy);
        hold.release();
        run.join().unwrap();
    });
}
