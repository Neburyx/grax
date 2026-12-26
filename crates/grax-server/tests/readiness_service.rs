//! A started service's own answer about its readiness, over a real store.

use std::process::Command;
use std::time::{Duration, Instant};

use grax::{Database, SchedulerConfig, StorageHealthState};
use grax_core::{PropKeyId, PropMap, Value};
use grax_server::readiness::{Readiness, Reason};
use grax_server::{ExecutionService, HostedOptions, ReleaseStatus, ServerConfig};
use grax_storage::{Database as StorageDatabase, StorageError};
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

const CHILD_STORE: &str = "GRAX_TEST_READINESS_CHILD_STORE";

/// The child's half of the test below: a commit too large for the log fails, then it asks the
/// service.
#[test]
fn log_limit_child_entrypoint() {
    let Some(path) = std::env::var_os(CHILD_STORE) else {
        return;
    };
    let storage = StorageDatabase::create(path).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    wait_for(&service, Readiness::Ready);

    let value = PropMap::from([(PropKeyId(1), Value::Str("x".repeat(32 * 1024)))]);
    // One transaction larger than the limit: the engine starts a new log before many small commits
    // could fill one, and the log takes a commit before anything else does.
    let writer = storage.begin_write().unwrap();
    for _ in 0..400 {
        writer.create_node(Vec::new(), value.clone()).unwrap();
    }
    let failed = writer.commit().err();
    assert!(
        matches!(&failed, Some(StorageError::CommitUnknown { cause }) if matches!(**cause, StorageError::Io(_))),
        "{failed:?}"
    );
    assert!(
        storage.write_refusal().is_none(),
        "only the write check can tell the service"
    );

    let reasons = wait_for(&service, Readiness::NotReady);
    assert!(reasons.contains(&Reason::WriteCheckFailing), "{reasons:?}");
    println!("child: write check failing");
}

/// A file size limit, set by the shell of a child process, makes an append to the log fail. The
/// service's polls see the failed commit and ask the store whether it takes writes.
#[cfg(unix)]
#[test]
fn a_store_that_stops_taking_writes_fails_the_write_check() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readiness-writes").unwrap(),
    );
    let output = Command::new("sh")
        // `XFSZ` is ignored, so that the write fails instead of the signal ending the process. The
        // limit leaves room for the profile an instrumented build writes, or coverage is lost.
        .args(["-c", "trap '' XFSZ; ulimit -f 8192; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "log_limit_child_entrypoint", "--nocapture"])
        .env(CHILD_STORE, authority.path().unwrap())
        .output()
        .unwrap();
    let shown = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && shown.contains("child: write check failing"),
        "{shown}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    authority.checked_cleanup().unwrap();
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
