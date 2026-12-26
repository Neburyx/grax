//! A scheduler that keeps failing, and one that has stopped under a running service, each said alike
//! on every surface. One test, as it takes the process's log.

mod support;

#[path = "cross_surface/surfaces.rs"]
mod surfaces;

use std::time::Duration;

use grax::{Database, SchedulerConfig};
use grax_core::{LabelId, PropKeyId, PropMap, Value};
use grax_server::readiness::{Readiness, Reason};
use grax_server::{ExecutionService, ServerConfig};
use grax_storage::Database as StorageDatabase;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use surfaces::{Expected, Log, Walk, READY};

#[tokio::test]
async fn every_surface_says_what_the_scheduler_does_to_readiness() {
    const HOUR: Duration = Duration::from_secs(3600);
    let log = Log::take();
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-surface-scheduler").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let props = PropMap::from([(PropKeyId(1), Value::Int(1))]);
    storage.create_node(vec![LabelId(1)], props).unwrap();
    storage.create_index(LabelId(1), PropKeyId(1)).unwrap();
    // The backfill is due, so the first tick meets the refusal, and then waits for an hour.
    storage.refuse_next_maintenance_admission_for_test();
    let config = SchedulerConfig {
        batch_size: 4,
        poll_interval: HOUR,
        base_backoff: HOUR,
        max_backoff: HOUR,
    };
    let database = Database::from_storage(storage, config).unwrap();
    let scheduler = database.clone();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let mut walk = Walk::new(&service, &log);

    let at_ceiling = Expected {
        readiness: Readiness::Degraded,
        reasons: &[Reason::SchedulerFailing],
        failures: 1,
        at_ceiling: true,
        ..READY
    };
    walk.not_above(at_ceiling).await;

    scheduler.begin_shutdown();
    walk.not_above(Expected {
        readiness: Readiness::NotReady,
        reasons: &[Reason::SchedulerStopped, Reason::SchedulerFailing],
        scheduler: "stopped",
        ..at_ceiling
    })
    .await;
}
