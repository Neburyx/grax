//! A started service's own answer about its readiness, over a real store.

use std::time::{Duration, Instant};

use grax::{Database, SchedulerConfig, StorageHealthState};
use grax_server::readiness::{Readiness, Reason};
use grax_server::{ExecutionService, HostedOptions, ReleaseStatus, ServerConfig};
use grax_storage::Database as StorageDatabase;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn wait_for(service: &ExecutionService, wanted: Readiness) -> Vec<Reason> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let assessment = service.readiness().evaluation.assessment;
        if assessment.readiness == wanted {
            return assessment.reasons;
        }
        assert!(Instant::now() < deadline, "{assessment:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_store_whose_every_read_fails_is_neither_healthy_nor_ready() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readiness-reads").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    wait_for(&service, Readiness::Ready);

    storage.force_read_failures_for_test(true);
    let reasons = wait_for(&service, Readiness::NotReady);
    assert_eq!(reasons, [Reason::ReadCheckFailing]);
    let health = service.readiness().evaluation.assessment.health;
    assert_eq!(health, StorageHealthState::Unknown);
    assert_eq!(
        storage.storage_health().state,
        StorageHealthState::Healthy,
        "only the read check sees these failures"
    );

    storage.force_read_failures_for_test(false);
    wait_for(&service, Readiness::Ready);
}

#[test]
fn a_hosted_shutdown_ends_the_polls_and_releases_the_database() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readiness-release").unwrap(),
    );
    let database = Database::create(authority.path().unwrap()).unwrap();
    let service =
        ExecutionService::start_hosted(database, ServerConfig::default(), HostedOptions::default())
            .unwrap();
    wait_for(&service, Readiness::Ready);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let report = runtime
        .block_on(grax_server::shutdown(service.clone()))
        .unwrap();

    assert_eq!(report.failed_step(), None);
    assert!(
        matches!(
            report.release_status(),
            Some(ReleaseStatus::Released { .. })
        ),
        "{report:?}"
    );
    let stopped = service.readiness().evaluation.assessment;
    assert_eq!(stopped.readiness, Readiness::NotReady);
    assert_eq!(stopped.reasons.first(), Some(&Reason::Stopped));
}
