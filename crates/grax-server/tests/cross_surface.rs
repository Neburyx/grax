//! The states of a store and of its memory, each said alike by the in-process answer, both health
//! transports, `GET /ready`, the metrics and the logged change. One test, as it takes the process's log.

mod support;

#[path = "cross_surface/surfaces.rs"]
mod surfaces;

use std::time::Duration;

use grax::{Database, PressureState, SchedulerConfig, StorageHealthState as Health};
use grax_core::MemoryOwner;
use grax_server::readiness::{ObservedCondition, Readiness, Reason};
use grax_server::{ExecutionService, ServerConfig};
use grax_storage::{Database as StorageDatabase, FaultSite, FaultStatusKind, StallSignal};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use surfaces::{field, Expected, Log, Walk, READY};

const fn not_ready(reasons: &'static [Reason]) -> Expected {
    Expected {
        readiness: Readiness::NotReady,
        reasons,
        ..READY
    }
}

const fn health(state: Health, expected: Expected) -> Expected {
    Expected {
        health: state,
        observed: state,
        ..expected
    }
}

#[tokio::test]
async fn every_surface_gives_one_answer_in_each_state_of_the_store_and_its_memory() {
    use ObservedCondition::{Absent, Unknown};
    const STALLED: &[Reason] = &[Reason::Stalled];
    const PRESSED: &[Reason] = &[Reason::MemoryPressure];
    const BOTH: &[Reason] = &[Reason::Stalled, Reason::MemoryPressure];
    const HOUR: Duration = Duration::from_secs(3600);

    let log = Log::take();
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cross-surface").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    // One tick at the start and none after, so that the scheduler's figures stand still.
    let config = SchedulerConfig {
        poll_interval: HOUR,
        base_backoff: HOUR,
        max_backoff: HOUR,
        ..SchedulerConfig::default()
    };
    let database = Database::from_storage(storage.clone(), config).unwrap();
    let governor = database.governor().clone();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let press = || {
        let most = governor.cap() / 10 * 9;
        governor
            .try_reserve(MemoryOwner::Query, most.saturating_sub(governor.in_use()))
            .unwrap()
    };
    let mut walk = Walk::new(&service, &log);

    // The first poll's line may be followed by readings that raise no line.
    walk.not_above(READY).await;

    storage.force_stall_signal_for_test(Some(StallSignal::Unknown));
    walk.same(health(
        Health::Unknown,
        not_ready(&[Reason::StorageUnknown]),
    ))
    .await;

    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    walk.same(health(Health::Stalled, not_ready(STALLED))).await;

    storage.force_stall_signal_for_test(None);
    walk.not_above(Expected {
        held: &[(Reason::Stalled, Absent)],
        ..not_ready(STALLED)
    })
    .await;
    // The hold runs out.
    walk.same(READY).await;

    let reserved = press();
    walk.same(Expected {
        pressure: Some(PressureState::Pressure),
        ..not_ready(PRESSED)
    })
    .await;

    drop(reserved);
    walk.not_above(Expected {
        held: &[(Reason::MemoryPressure, Absent)],
        ..not_ready(PRESSED)
    })
    .await;

    // A stall while pressure is still held, then both held, then one unknown. Memory is pressed and
    // released again before each, so that none of them outlasts the hold of pressure.
    let reserved = press();
    walk.not_above(Expected {
        pressure: Some(PressureState::Pressure),
        ..not_ready(PRESSED)
    })
    .await;
    drop(reserved);
    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    walk.not_above(health(
        Health::Stalled,
        Expected {
            held: &[(Reason::MemoryPressure, Absent)],
            ..not_ready(BOTH)
        },
    ))
    .await;

    let reserved = press();
    walk.not_above(health(
        Health::Stalled,
        Expected {
            pressure: Some(PressureState::Pressure),
            ..not_ready(BOTH)
        },
    ))
    .await;
    drop(reserved);
    storage.force_stall_signal_for_test(None);
    walk.not_above(Expected {
        held: &[(Reason::Stalled, Absent), (Reason::MemoryPressure, Absent)],
        ..not_ready(BOTH)
    })
    .await;

    // The stall's own hold is as short, so both are made again before one turns unknown.
    let reserved = press();
    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    walk.not_above(health(
        Health::Stalled,
        Expected {
            pressure: Some(PressureState::Pressure),
            ..not_ready(BOTH)
        },
    ))
    .await;
    drop(reserved);
    storage.force_stall_signal_for_test(None);
    walk.not_above(Expected {
        held: &[(Reason::Stalled, Absent), (Reason::MemoryPressure, Absent)],
        ..not_ready(BOTH)
    })
    .await;
    storage.force_stall_signal_for_test(Some(StallSignal::Unknown));
    walk.not_above(health(
        Health::Unknown,
        Expected {
            held: &[(Reason::Stalled, Unknown), (Reason::MemoryPressure, Absent)],
            ..not_ready(&[
                Reason::StorageUnknown,
                Reason::Stalled,
                Reason::MemoryPressure,
            ])
        },
    ))
    .await;

    storage.force_stall_signal_for_test(None);
    walk.same(READY).await;

    let _ = storage.report_status_for_test(FaultStatusKind::Io, "IO error: x", FaultSite::Flush);
    walk.not_above(health(
        Health::WriteUnavailable,
        not_ready(&[Reason::WriteUnavailable]),
    ))
    .await;

    // The read check refuses a store whose corruption is on record.
    let _ = storage.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    walk.same(health(
        Health::Failed,
        not_ready(&[Reason::StorageFailed, Reason::ReadCheckFailing]),
    ))
    .await;

    let generations: Vec<u64> = log
        .changes()
        .iter()
        .map(|line| field(line, "generation").parse().unwrap())
        .collect();
    assert!(
        generations.windows(2).all(|pair| pair[0] < pair[1]),
        "{generations:?}"
    );
}
