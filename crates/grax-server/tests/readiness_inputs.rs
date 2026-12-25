//! The readiness policy over what a real store and its scheduler report.

use std::time::{Duration, Instant};

use grax::{Database, SchedulerConfig};
use grax_core::{LabelId, PropKeyId, PropMap, Value};
use grax_server::readiness::{
    assess, Assessment, Observation, ReadCheckOutcome, Readiness, Reason, StorageReading,
    WriteCheckOutcome,
};
use grax_server::ServiceState;
use grax_storage::{Database as StorageDatabase, FaultSite, FaultStatusKind};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// What a running service would observe of `database`, with both checks passing.
fn observe(database: &Database) -> Observation {
    let health = database.storage_health();
    Observation {
        lifecycle: ServiceState::Running,
        storage: Some(StorageReading {
            health: health.state,
            stall: health.stall,
        }),
        write_check: WriteCheckOutcome::Passed,
        read_check: ReadCheckOutcome::Passed,
        maintenance: database.reads_held_by_maintenance(),
        scheduler: database.scheduler_state(),
        scheduler_ticks: database.scheduler_observation(),
        memory_pressure: database
            .memory_pressure()
            .ok()
            .map(|pressure| pressure.state),
    }
}

fn verdict(database: &Database) -> (Readiness, Vec<Reason>) {
    let Assessment {
        readiness, reasons, ..
    } = assess(&observe(database));
    (readiness, reasons)
}

#[test]
fn a_failure_of_one_request_leaves_a_store_ready() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readiness-request").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let ready = (Readiness::Ready, Vec::new());
    assert_eq!(verdict(&database), ready);

    for (kind, message, site) in [
        (FaultStatusKind::Io, "IO error: x", FaultSite::Read),
        (FaultStatusKind::Busy, "Resource busy: x", FaultSite::Commit),
    ] {
        let _ = storage.report_status_for_test(kind, message, site);
        assert_eq!(verdict(&database), ready, "{message}");
    }

    let _ = storage.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    assert_eq!(
        verdict(&database),
        (Readiness::NotReady, vec![Reason::StorageFailed])
    );

    drop((database, storage));
    authority.checked_cleanup().unwrap();
}

#[test]
fn a_scheduler_that_fails_at_its_longest_wait_degrades_a_ready_server() {
    const HOUR: Duration = Duration::from_secs(3600);
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readiness-scheduler").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    storage
        .create_node(
            vec![LabelId(1)],
            PropMap::from([(PropKeyId(1), Value::Int(1))]),
        )
        .unwrap();
    storage.create_index(LabelId(1), PropKeyId(1)).unwrap();
    // The backfill is due, so the first tick meets the refusal, and then waits for an hour.
    storage.refuse_next_maintenance_admission_for_test();
    let config = SchedulerConfig {
        batch_size: 4,
        poll_interval: HOUR,
        base_backoff: HOUR,
        max_backoff: HOUR,
    };
    let database = Database::from_storage(storage.clone(), config).unwrap();

    let deadline = Instant::now() + Duration::from_secs(30);
    while database.scheduler_consecutive_failures() == 0 {
        assert!(Instant::now() < deadline, "no tick failed");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        verdict(&database),
        (Readiness::Degraded, vec![Reason::SchedulerFailing])
    );

    drop((database, storage));
    authority.checked_cleanup().unwrap();
}
