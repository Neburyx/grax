//! Reclamation prices its writes before it makes them. A debug assertion holds the two equal, so
//! each shape of reclamation is driven through it here.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::{
    CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState, JobKind,
    JobRecord, JobStatus, SegmentOutcome,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;

const PROP: PropKeyId = PropKeyId(1);

type Ids = (IndexId, Generation);

fn owned(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

fn failed(db: &Database, label: u32) -> Ids {
    db.create_node(
        vec![LabelId(label)],
        BTreeMap::from([(PROP, Value::Map(Default::default()))]),
    )
    .unwrap();
    let job = db.create_index(LabelId(label), PROP).unwrap();
    let finished =
        (0..100).any(|_| db.run_index_job_segment(job, 100).unwrap() != SegmentOutcome::Progressed);
    assert!(finished, "job {job:?} did not finish");
    let ids = definition(db, label).unwrap();
    assert_eq!(catalog_row(db, ids).state, IndexState::Failed);
    ids
}

fn definition(db: &Database, label: u32) -> Option<Ids> {
    let read = db.snapshot_read().unwrap();
    read.index_definition(label, PROP.get()).unwrap()
}

fn catalog_row(db: &Database, ids: Ids) -> CatalogRow {
    let read = db.snapshot_read().unwrap();
    read.index_catalog(ids.0.get(), ids.1.get())
        .unwrap()
        .unwrap()
}

/// The row moved to `Dropping` under `job`, with `error` kept, and `job` is its cleanup.
fn assert_retired(db: &Database, label: u32, ids: Ids, job: IndexJobId, error: &Option<String>) {
    assert_eq!(
        catalog_row(db, ids),
        CatalogRow {
            state: IndexState::Dropping,
            error: error.clone(),
            watermark: None,
            job_id: Some(job),
        }
    );
    let read = db.snapshot_read().unwrap();
    let record = read.index_job(job.get()).unwrap().unwrap();
    assert_eq!(
        record,
        JobRecord {
            kind: JobKind::Drop,
            index_id: ids.0,
            generation: ids.1,
            label: LabelId(label),
            prop: PROP,
            status: JobStatus::Dropping,
            error: None,
            progress: None,
        }
    );
}

#[test]
fn a_mapped_and_an_unmapped_generation_are_priced_as_they_are_written() {
    let owned = owned("cost-mapping");
    let db = owned.handle();

    let mapped = failed(db, 1);
    let error = catalog_row(db, mapped).error;
    assert!(error.is_some());
    let spawned = db.reclaim_failed_generations().unwrap();
    assert_eq!(spawned.len(), 1);
    assert_retired(db, 1, mapped, spawned[0], &error);
    assert_eq!(definition(db, 1), None, "the mapping was withdrawn");

    let unmapped = failed(db, 2);
    let error = catalog_row(db, unmapped).error;
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(LabelId(2), PROP, index_id, generation)
        .unwrap();
    w.commit().unwrap();
    let spawned = db.reclaim_failed_generations().unwrap();
    assert_eq!(spawned.len(), 1);
    assert_retired(db, 2, unmapped, spawned[0], &error);
    assert_eq!(definition(db, 2), Some((index_id, generation)));
    owned.close().unwrap();
}

#[test]
fn a_long_retained_error_and_a_wider_job_id_are_priced_as_they_are_written() {
    let owned = owned("cost-widths");
    let db = owned.handle();
    let generations = [failed(db, 1), failed(db, 2)];
    let error = Some("x".repeat(8 * 1024));
    let w = db.begin_write().unwrap();
    for ids in generations {
        let mut row = catalog_row(db, ids);
        row.error = error.clone();
        w.set_index_catalog(ids.0, ids.1, &row).unwrap();
    }
    // The next two job ids are 127 and 128, one and two bytes in an encoded record.
    let advanced = (0..200).any(|_| w.next_index_job_id().unwrap().get() == 126);
    assert!(advanced, "the job counter did not reach 126");
    w.commit().unwrap();

    let spawned = db.reclaim_failed_generations().unwrap();
    assert_eq!(spawned, [IndexJobId(127), IndexJobId(128)]);
    for ((label, ids), job) in (1..).zip(generations).zip(spawned) {
        assert_retired(db, label, ids, job, &error);
    }
    owned.close().unwrap();
}
