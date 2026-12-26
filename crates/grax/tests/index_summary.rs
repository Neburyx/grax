//! The facade answers with the store's own index and job counts.

use grax::{Database, IndexSummaryUnavailable, JobKind, JobStatus};
use grax_storage::{Database as StorageDatabase, SegmentOutcome};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn the_facade_counts_the_indexes_of_its_own_store() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("facade-summary").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let job = storage.create_index_named("Person", "age").unwrap().job_id;
    // Built before the facade starts its scheduler, which then has nothing left to change.
    while storage.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
    let expected = storage.index_summary(10).unwrap();
    assert_eq!(expected.generations.unwrap().online, 1);
    assert_eq!(
        expected
            .jobs
            .unwrap()
            .get(JobKind::Create, JobStatus::Online),
        1
    );
    assert_eq!(expected.backlog.unwrap().generations, 0);
    let database = Database::from_storage(storage, Default::default()).unwrap();

    assert_eq!(database.index_summary(10).unwrap(), expected);
    assert!(matches!(
        database.index_summary(1),
        Err(IndexSummaryUnavailable::RowBudget { budget: 1 })
    ));

    drop(database);
    authority.checked_cleanup().unwrap();
}
