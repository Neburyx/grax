//! Job history pruning keeps the record a `Failed` generation's reclamation reads, and what is
//! left of a failed generation whose record is already gone.
#![cfg(unix)]

mod bounded_support;
mod rows_support;

use bounded_support::Scheduler;
use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::tables::k_gen;
use grax_storage::{
    CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState, JobStatus,
    SchedulerConfig, SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use rows_support::rows_and_uuid;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PROP: PropKeyId = PropKeyId(1);

type Owned = OwnedTemporaryDatabase<Arc<Database>>;
type Ids = (IndexId, Generation);

fn owned(tag: &str) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new)).unwrap()
}

/// Reopens the store under `limits`.
fn reopen(owned: &mut Owned, limits: WriteLimits) {
    let path = owned.borrow().path().to_owned();
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("held").unwrap());
    let holder =
        OwnedTemporaryDatabase::create(&authority, |p| Database::create(p).map(Arc::new)).unwrap();
    drop(std::mem::replace(
        owned.handle_mut(),
        holder.handle().clone(),
    ));
    *owned.handle_mut() = Arc::new(Database::open_with_limits(&path, limits).unwrap());
    holder.close().unwrap();
}

fn capped(owned: &mut Owned, cap: u32) {
    reopen(
        owned,
        WriteLimits {
            max_index_job_history: cap,
            ..WriteLimits::default()
        },
    );
}

fn run(db: &Database, job: IndexJobId) {
    let finished =
        (0..100).any(|_| db.run_index_job_segment(job, 1).unwrap() != SegmentOutcome::Progressed);
    assert!(finished, "job {job:?} did not finish");
}

/// [`run`] a cleanup, whose record must then say that it removed its generation.
fn run_to_removed(db: &Database, job: IndexJobId) {
    run(db, job);
    let read = db.snapshot_read().unwrap();
    let record = read.index_job(job.get()).unwrap().unwrap();
    assert_eq!(record.status, JobStatus::Removed, "job {job:?}");
}

fn catalog_row(db: &Database, ids: Ids) -> Option<CatalogRow> {
    let read = db.snapshot_read().unwrap();
    read.index_catalog(ids.0.get(), ids.1.get()).unwrap()
}

fn present(db: &Database, job: IndexJobId) -> bool {
    let read = db.snapshot_read().unwrap();
    read.index_job(job.get()).unwrap().is_some()
}

fn definition(db: &Database, label: u32) -> Option<Ids> {
    let read = db.snapshot_read().unwrap();
    read.index_definition(label, PROP.get()).unwrap()
}

/// Physical `prop_index` keys under the generation's prefix.
fn entries(db: &Database, ids: Ids) -> usize {
    let lo = k_gen(ids.0.get(), ids.1.get());
    let hi = k_gen(ids.0.get(), ids.1.get() + 1);
    let read = db.snapshot_read().unwrap();
    let cursor = read.prop_index_cursor(
        Bound::Included(lo.as_slice()),
        Bound::Excluded(hi.as_slice()),
        None,
    );
    cursor.unwrap().map(Result::unwrap).count()
}

/// A backfill that writes two entries and then fails on a value it cannot encode.
fn failed(db: &Database, label: u32) -> (IndexJobId, Ids) {
    for value in [Value::Int(1), Value::Int(2), Value::Map(Default::default())] {
        db.create_node(vec![LabelId(label)], BTreeMap::from([(PROP, value)]))
            .unwrap();
    }
    let job = db.create_index(LabelId(label), PROP).unwrap();
    run(db, job);
    let ids = definition(db, label).unwrap();
    assert_eq!(catalog_row(db, ids).unwrap().state, IndexState::Failed);
    assert_eq!(catalog_row(db, ids).unwrap().job_id, Some(job));
    assert_eq!(entries(db, ids), 2);
    (job, ids)
}

/// A finished build over one node, whose create job an `Online` catalog row names.
fn online(db: &Database, label: u32) -> IndexJobId {
    db.create_node(
        vec![LabelId(label)],
        BTreeMap::from([(PROP, Value::Int(1))]),
    )
    .unwrap();
    let job = db.create_index(LabelId(label), PROP).unwrap();
    run(db, job);
    let row = catalog_row(db, definition(db, label).unwrap()).unwrap();
    assert_eq!((row.state, row.job_id), (IndexState::Online, Some(job)));
    job
}

/// Two more terminal records: a cancelled create and its finished cleanup.
fn cycle(db: &Database, label: u32) -> [IndexJobId; 2] {
    let create = db.create_index(LabelId(label), PROP).unwrap();
    let cleanup = db.drop_index(LabelId(label), PROP).unwrap();
    run(db, cleanup);
    [create, cleanup]
}

/// Points the definition of `label` at a fresh `Online` row, leaving its old generation unmapped.
fn remap(db: &Database, label: u32) -> Ids {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(LabelId(label), PROP, index_id, generation)
        .unwrap();
    let row = CatalogRow {
        state: IndexState::Online,
        error: None,
        watermark: None,
        job_id: None,
    };
    w.set_index_catalog(index_id, generation, &row).unwrap();
    w.commit().unwrap();
    (index_id, generation)
}

fn set_row(db: &Database, ids: Ids, row: &CatalogRow) {
    let w = db.begin_write().unwrap();
    w.set_index_catalog(ids.0, ids.1, row).unwrap();
    w.commit().unwrap();
}

#[test]
fn pruning_keeps_the_record_a_failed_generation_needs() {
    let mut owned = owned("retention-reclaim");
    capped(&mut owned, 1);
    let db = owned.handle();
    let (failed_job, ids) = failed(db, 1);
    let cycled = cycle(db, 2);

    db.refuse_next_maintenance_admission_for_test();
    assert!(db.reclaim_failed_generations().is_err());
    assert_eq!(catalog_row(db, ids).unwrap().state, IndexState::Failed);

    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(cycled.map(|job| present(db, job)), [false, false]);
    assert!(present(db, failed_job));

    let spawned = db.reclaim_failed_generations().unwrap();
    assert_eq!(spawned.len(), 1);
    run(db, spawned[0]);
    assert_eq!(catalog_row(db, ids), None);
    assert_eq!(entries(db, ids), 0);

    // Nothing names the old record now, so it is the oldest one to go.
    assert_eq!(db.prune_index_job_history().unwrap(), 1);
    assert!(!present(db, failed_job));
    assert!(present(db, spawned[0]));
    owned.close().unwrap();
}

#[test]
fn a_named_record_counts_toward_the_cap_and_an_online_reference_protects_nothing() {
    let mut owned = owned("retention-boundary");
    let db = owned.handle();
    let (failed_job, _) = failed(db, 1);
    let online_job = online(db, 2);
    let cycled = cycle(db, 3);
    let all = [failed_job, online_job, cycled[0], cycled[1]];

    capped(&mut owned, 4);
    let db = owned.handle();
    let before = db.commit_seq().unwrap();
    assert_eq!(db.prune_index_job_history().unwrap(), 0);
    assert_eq!(db.commit_seq().unwrap(), before);
    assert_eq!(all.map(|job| present(db, job)), [true; 4]);

    capped(&mut owned, 3);
    let db = owned.handle();
    assert_eq!(db.prune_index_job_history().unwrap(), 1);
    assert_eq!(
        all.map(|job| present(db, job)),
        [true, false, true, true],
        "the oldest record no failed generation names"
    );
    owned.close().unwrap();
}

#[test]
fn only_named_records_above_the_cap_are_a_no_op() {
    let mut owned = owned("retention-all-named");
    let db = owned.handle();
    let (first, _) = failed(db, 1);
    let (second, _) = failed(db, 2);

    for cap in [1, 0] {
        capped(&mut owned, cap);
        let db = owned.handle();
        let before = db.commit_seq().unwrap();
        assert_eq!(db.prune_index_job_history().unwrap(), 0, "cap {cap}");
        assert_eq!(db.commit_seq().unwrap(), before, "cap {cap}");
        assert!(present(db, first) && present(db, second), "cap {cap}");
    }

    let cycled = cycle(owned.handle(), 3);
    capped(&mut owned, 1);
    let db = owned.handle();
    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(cycled.map(|job| present(db, job)), [false, false]);
    assert!(present(db, first) && present(db, second));
    owned.close().unwrap();
}

#[test]
fn a_record_named_twice_is_set_aside_once() {
    let mut owned = owned("retention-named-twice");
    capped(&mut owned, 1);
    let db = owned.handle();
    let (failed_job, ids) = failed(db, 1);
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.commit().unwrap();
    set_row(db, (index_id, generation), &catalog_row(db, ids).unwrap());
    let cycled = cycle(db, 2);

    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(cycled.map(|job| present(db, job)), [false, false]);
    assert!(present(db, failed_job));
    owned.close().unwrap();
}

#[test]
fn a_named_record_is_kept_whatever_identity_it_carries() {
    let mut owned = owned("retention-identity");
    capped(&mut owned, 1);
    let db = owned.handle();
    let (failed_job, ids) = failed(db, 1);
    let mut record = db
        .snapshot_read()
        .unwrap()
        .index_job(failed_job.get())
        .unwrap()
        .unwrap();
    assert_eq!(record.status, JobStatus::Failed);
    record.index_id = IndexId(999);
    record.generation = Generation(999);
    let w = db.begin_write().unwrap();
    w.set_index_job(failed_job, &record).unwrap();
    w.commit().unwrap();
    let cycled = cycle(db, 2);

    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(cycled.map(|job| present(db, job)), [false, false]);
    assert!(present(db, failed_job));
    assert_eq!(db.reclaim_failed_generations().unwrap().len(), 1);
    assert_eq!(catalog_row(db, ids).unwrap().state, IndexState::Dropping);
    owned.close().unwrap();
}

/// Runs a scheduler until it has found nothing to do once, then stops it.
fn sweep(db: &Arc<Database>) {
    let config = SchedulerConfig {
        batch_size: 4,
        poll_interval: Duration::from_secs(3600),
        base_backoff: Duration::from_secs(3600),
        max_backoff: Duration::from_secs(3600),
    };
    let mut scheduler = Scheduler::spawn(db, config);
    let deadline = Instant::now() + Duration::from_secs(60);
    while scheduler.idle_waits() == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let idle = scheduler.idle_waits();
    scheduler.stop();
    assert!(idle >= 1, "the scheduler completed an idle sweep");
}

#[test]
fn a_failed_generation_without_its_record_is_recovered_only_by_drop_or_recreate() {
    let mut owned = owned("retention-recordless");
    let db = owned.handle();
    let generations = [failed(db, 1).1, failed(db, 2).1, failed(db, 3).1];
    // What pruning the record used to leave: a row naming a job that has none.
    let gone = IndexJobId(999_999);
    let rows = generations.map(|ids| {
        let mut row = catalog_row(db, ids).unwrap();
        row.job_id = Some(gone);
        set_row(db, ids, &row);
        row
    });
    assert!(!present(db, gone));
    let [dropped, recreated, unmapped] = generations;
    let replacement = remap(db, 3);

    let untouched = |db: &Database| {
        let before = db.commit_seq().unwrap();
        assert!(db.reclaim_failed_generations().unwrap().is_empty());
        assert_eq!(db.commit_seq().unwrap(), before);
        for (ids, row) in generations.iter().zip(&rows) {
            assert_eq!(catalog_row(db, *ids).as_ref(), Some(row));
            assert_eq!(entries(db, *ids), 2);
        }
    };
    untouched(db);
    reopen(&mut owned, WriteLimits::default());
    let db = owned.handle();
    untouched(db);
    sweep(db);
    untouched(db);

    let cleanup = db.drop_index(LabelId(1), PROP).unwrap();
    run(db, cleanup);
    assert_eq!(catalog_row(db, dropped), None);
    assert_eq!(entries(db, dropped), 0);
    assert_eq!(definition(db, 1), None);

    db.create_index(LabelId(2), PROP).unwrap();
    let cleanup = catalog_row(db, recreated).unwrap().job_id.unwrap();
    assert_ne!(cleanup, gone);
    run(db, cleanup);
    assert_eq!(catalog_row(db, recreated), None);
    assert_eq!(entries(db, recreated), 0);

    let cleanup = db.drop_index(LabelId(3), PROP).unwrap();
    run(db, cleanup);
    assert_eq!(catalog_row(db, replacement), None);
    db.create_index(LabelId(3), PROP).unwrap();
    assert_eq!(catalog_row(db, unmapped).as_ref(), Some(&rows[2]));
    assert_eq!(entries(db, unmapped), 2);
    owned.close().unwrap();
}

#[test]
fn chunked_reclamation_of_failed_backfills_ends_like_one_commit() {
    let mut chunked = owned("retention-chunks");
    let mut single = owned("retention-one-commit");
    let generations = [1, 2, 3].map(|label| failed(chunked.handle(), label).1);
    assert_eq!(
        [1, 2, 3].map(|label| failed(single.handle(), label).1),
        generations
    );
    // Retiring one of these takes four writes, so seven admit one generation to a chunk.
    let under = WriteLimits {
        max_write_mutations: 7,
        ..WriteLimits::default()
    };
    reopen(&mut chunked, under);
    reopen(&mut single, WriteLimits::default());
    let (db, twin) = (chunked.handle(), single.handle());
    let ((before, uuid), (twin_before, twin_uuid)) = (rows_and_uuid(db), rows_and_uuid(twin));
    assert!(before == twin_before, "the twins differ before the call");
    let seq = db.commit_seq().unwrap();
    assert_eq!(twin.commit_seq().unwrap(), seq);

    let reclaim = |store: &Database, commits| {
        let before = store.commit_seq().unwrap();
        let cleanups = store.reclaim_failed_generations().unwrap();
        assert_eq!(store.commit_seq().unwrap() - before, commits);
        assert_eq!(cleanups.len(), 3);
        cleanups
    };
    let (cleanups, twin_cleanups) = (reclaim(db, 3), reclaim(twin, 1));
    // A cleanup segment needs more room than the cap the reclamation ran under.
    reopen(&mut chunked, WriteLimits::default());
    let db = chunked.handle();
    for (store, cleanups) in [(db, cleanups), (twin, twin_cleanups)] {
        for job in cleanups {
            run_to_removed(store, job);
        }
        for (label, ids) in (1..).zip(generations) {
            assert_eq!(entries(store, ids), 0);
            assert_eq!(catalog_row(store, ids), None);
            assert_eq!(definition(store, label), None);
        }
    }

    // All but each store's own id, unchanged, and its commit counter, two further for the two more
    // chunks.
    let ((after, kept), (twin_after, twin_kept)) = (rows_and_uuid(db), rows_and_uuid(twin));
    assert!(after == twin_after, "the stores differ after the cleanups");
    assert_eq!((kept, twin_kept), (uuid, twin_uuid));
    assert_eq!(db.commit_seq().unwrap(), twin.commit_seq().unwrap() + 2);
    chunked.close().unwrap();
    single.close().unwrap();
}

#[test]
fn a_generation_skipped_by_the_limits_keeps_its_record_through_pruning() {
    let mut owned = owned("retention-skipped");
    let db = owned.handle();
    let (failed_job, ids) = failed(db, 1);
    let cycled = cycle(db, 2);
    // One write short of retiring the generation.
    let under = WriteLimits {
        max_write_mutations: 3,
        max_index_job_history: 1,
        ..WriteLimits::default()
    };
    reopen(&mut owned, under);
    let db = owned.handle();

    let skipped = db.reclaim_failed_generations();
    assert!(
        matches!(skipped, Err(StorageError::WriteTooLarge { .. })),
        "{skipped:?}"
    );
    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(cycled.map(|job| present(db, job)), [false, false]);
    assert!(present(db, failed_job));

    capped(&mut owned, 1);
    let db = owned.handle();
    let cleanups = db.reclaim_failed_generations().unwrap();
    assert_eq!(cleanups.len(), 1);
    run_to_removed(db, cleanups[0]);
    assert_eq!(catalog_row(db, ids), None);
    assert_eq!(entries(db, ids), 0);
    owned.close().unwrap();
}
