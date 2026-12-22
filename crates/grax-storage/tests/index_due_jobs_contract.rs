//! `Database::due_index_jobs` returns every due job from one snapshot, its list reserved from the
//! governor before it is allocated; a governor too small to hold it is a typed refusal, never a
//! shorter list, and the reservation is released when the list passes to the caller.
#![cfg(unix)]

use grax_core::{LabelId, MemoryOwner, PropKeyId};
use grax_storage::{Database, IndexJobId, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const PROP: PropKeyId = PropKeyId(1);
const JOBS: usize = 5;

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

#[test]
fn every_due_job_is_returned_and_the_reservation_is_exact_and_released() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("due").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let created: Vec<IndexJobId> = (0..JOBS as u32)
        .map(|label| db.create_index(LabelId(label), PROP).unwrap())
        .collect();
    let bytes = JOBS * size_of::<IndexJobId>();

    Database::arm_staging_log_for_test(8, None);
    assert_eq!(db.due_index_jobs().unwrap(), created);
    // Observed while the list is being built, at the exact figure, then released.
    assert_eq!(
        Database::take_staging_log_for_test().unwrap(),
        [("due jobs", bytes)]
    );
    assert_eq!(staged(db), 0);

    // Exactly the list's bytes free: it is returned whole. One byte fewer: a typed refusal, not a
    // shorter list. Either way the governor ends where it began.
    let gov = db.governor();
    let start = gov.in_use();
    let at = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - start - bytes)
        .unwrap();
    assert_eq!(gov.cap() - gov.in_use(), bytes);
    let held = gov.in_use();
    assert_eq!(db.due_index_jobs().unwrap(), created);
    assert_eq!(gov.in_use(), held);
    drop(at);
    assert_eq!(gov.in_use(), start);
    let below = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - start - (bytes - 1))
        .unwrap();
    assert_eq!(gov.cap() - gov.in_use(), bytes - 1);
    let held = gov.in_use();
    Database::arm_staging_log_for_test(8, None);
    let Err(StorageError::Resource(limit)) = db.due_index_jobs() else {
        panic!("expected a staging refusal");
    };
    assert_eq!(
        (limit.owner, limit.requested),
        (MemoryOwner::JobStaging, bytes)
    );
    assert!(Database::take_staging_log_for_test().unwrap().is_empty());
    assert_eq!(gov.in_use(), held);
    drop(below);
    assert_eq!(gov.in_use(), start);
    assert_eq!(db.due_index_jobs().unwrap(), created);
    assert_eq!(gov.in_use(), start);
}
