//! Cleanup refuses a stored key too short to hold its fixed parts, and both segment scans release
//! their traversal before the first mutation. The probe wraps the real mutation batch and counts
//! the cursors live at each write.

use std::cell::{Cell, RefCell};

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::*;
use crate::kv::{
    point::PointRead,
    traversal::{BorrowingCursor, BorrowingTraversal},
};
use crate::IndexReadProduct as _;

mod cleanup_resume;
mod no_search;
mod same_value;
mod scan_end;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);

struct Probe<'a, B: MutationBatch> {
    inner: &'a mut B,
    live: Cell<usize>,
    opened: Cell<usize>,
    /// The family whose traversals `scans` counts: the one the segment's list is read from.
    scanned: CfId,
    scans: Cell<usize>,
    scans_before_writes: Cell<usize>,
    fail_at: Cell<Option<usize>>,
    mutations: Cell<usize>,
    live_at_mutation: RefCell<Vec<usize>>,
    events: RefCell<Events>,
}

/// The most events one probe keeps; reading a log that lost one fails the test.
const EVENT_CAPACITY: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    /// A traversal of a family, from the given start.
    Opened(CfId, Start),
    /// A mutation of a family's key, and whether it removes the row.
    Wrote(CfId, Vec<u8>, bool),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Start {
    Included(Vec<u8>),
    Excluded(Vec<u8>),
    Unbounded,
}

#[derive(Default)]
struct Events {
    seen: Vec<Event>,
    overflowed: bool,
}

fn key_bytes(key: LogicalValue<'_>) -> Vec<u8> {
    match key {
        LogicalValue::Bytes(bytes) => bytes.to_vec(),
        LogicalValue::U32(id) => id.to_be_bytes().to_vec(),
        LogicalValue::U64(id) => id.to_be_bytes().to_vec(),
        LogicalValue::Utf8(name) => name.as_bytes().to_vec(),
        other => panic!("unexpected key kind {other:?}"),
    }
}

struct ProbeCursor<'b, C> {
    inner: C,
    live: &'b Cell<usize>,
    calls: usize,
    fail_at: Option<usize>,
}

impl<C: BorrowingCursor> BorrowingCursor for ProbeCursor<'_, C> {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError> {
        let call = self.calls;
        self.calls += 1;
        if self.fail_at == Some(call) {
            return Err(StorageError::Corrupt("forced scan error".to_owned()));
        }
        self.inner.next_entry()
    }
}

impl<C> Drop for ProbeCursor<'_, C> {
    fn drop(&mut self) {
        self.live.set(self.live.get() - 1);
    }
}

impl<B: MutationBatch> PointRead for Probe<'_, B> {
    type Guard = B::Guard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.inner.point_get(family, key)
    }
}

impl<B: MutationBatch> BorrowingTraversal for Probe<'_, B> {
    type Cursor<'batch>
        = ProbeCursor<'batch, B::Cursor<'batch>>
    where
        Self: 'batch;

    fn traverse<'batch>(
        &'batch self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor<'batch>, StorageError> {
        self.event(Event::Opened(
            family,
            match bounds.start {
                TraversalBound::Included(key) => Start::Included(key_bytes(key)),
                TraversalBound::Excluded(key) => Start::Excluded(key_bytes(key)),
                TraversalBound::Unbounded => Start::Unbounded,
            },
        ));
        let inner = (*self.inner).traverse(family, bounds)?;
        self.live.set(self.live.get() + 1);
        self.opened.set(self.opened.get() + 1);
        if family == self.scanned {
            self.scans.set(self.scans.get() + 1);
        }
        Ok(ProbeCursor {
            inner,
            live: &self.live,
            calls: 0,
            fail_at: self.fail_at.get(),
        })
    }
}

impl<B: MutationBatch> Probe<'_, B> {
    fn event(&self, event: Event) {
        let mut events = self.events.borrow_mut();
        if events.seen.len() < EVENT_CAPACITY {
            events.seen.push(event);
        } else {
            events.overflowed = true;
        }
    }

    fn wrote(&self, family: CfId, key: LogicalValue<'_>, removes: bool) {
        self.event(Event::Wrote(family, key_bytes(key), removes));
    }

    /// Every traversal and mutation so far, in order.
    fn events(&self) -> Vec<Event> {
        let events = self.events.borrow();
        assert!(!events.overflowed, "the probe lost events");
        events.seen.clone()
    }

    fn note(&self) {
        if self.mutations.get() == 0 {
            self.scans_before_writes.set(self.scans.get());
        }
        self.mutations.set(self.mutations.get() + 1);
        self.live_at_mutation.borrow_mut().push(self.live.get());
    }
}

impl<B: MutationBatch> MutationBatch for Probe<'_, B> {
    fn blind_put(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError> {
        self.note();
        self.wrote(family, key, false);
        self.inner.blind_put(family, key, value)
    }

    fn blind_delete(&mut self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError> {
        self.note();
        self.wrote(family, key, true);
        self.inner.blind_delete(family, key)
    }

    fn put_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.note();
        self.wrote(family, key, false);
        self.inner.put_with_prior(family, key, value)
    }

    fn delete_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.note();
        self.wrote(family, key, true);
        self.inner.delete_with_prior(family, key)
    }
}

impl<'a, B: MutationBatch> Probe<'a, B> {
    /// A probe that counts `scanned`'s traversals and fails nothing.
    fn over(inner: &'a mut B, scanned: CfId) -> Self {
        Self {
            inner,
            live: Cell::new(0),
            opened: Cell::new(0),
            scanned,
            scans: Cell::new(0),
            scans_before_writes: Cell::new(0),
            fail_at: Cell::new(None),
            mutations: Cell::new(0),
            live_at_mutation: RefCell::new(Vec::new()),
            events: RefCell::default(),
        }
    }
}

struct Report {
    opened: usize,
    /// Traversals of the list's own family made before the first mutation.
    scans: usize,
    live_at_return: usize,
    mutations: usize,
    live_at_mutation: Vec<usize>,
    /// A harmless write made through the probe after the segment returned.
    after: Result<(), StorageError>,
}

/// Runs one segment body against a probe over the real batch of a maintenance transaction, which
/// is dropped (rolled back) afterwards. The guards are read first and the batch opened after, as
/// the production entry point does.
fn probed(
    db: &Database,
    job: IndexJobId,
    cleanup: bool,
    size: u64,
    fail_at: Option<usize>,
) -> (Result<SegmentOutcome, StorageError>, Report) {
    let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
    let session = w.session();
    let (record, row) = {
        let view = IndexJobRead::new(session.local_read());
        let record = view.index_job(job.get()).unwrap().unwrap();
        let row = if cleanup {
            drop_segment_active_row(&view, job.get(), &record)
        } else {
            create_segment_active_row(&view, job.get(), &record)
        }
        .unwrap()
        .unwrap();
        (record, row)
    };
    let mut tables = session.mutation_batch().unwrap();
    let mut probe = Probe {
        inner: &mut tables,
        live: Cell::new(0),
        opened: Cell::new(0),
        scanned: if cleanup {
            CfId::PropIndex
        } else {
            CfId::LabelIndex
        },
        scans: Cell::new(0),
        scans_before_writes: Cell::new(0),
        fail_at: Cell::new(fail_at),
        mutations: Cell::new(0),
        live_at_mutation: RefCell::new(Vec::new()),
        events: RefCell::default(),
    };
    let mut budget = SegmentBudget::new(w.limits);
    let result = if cleanup {
        let positions = ResumePositions::default();
        let mut resume = Resume::new(&positions);
        run_drop_segment(
            &mut probe,
            &row,
            job.get(),
            &record,
            size,
            &mut budget,
            &mut resume,
        )
    } else {
        run_create_segment(&mut probe, &row, job.get(), &record, size, &mut budget)
    };
    let mut report = Report {
        opened: probe.opened.get(),
        scans: probe.scans_before_writes.get(),
        live_at_return: probe.live.get(),
        mutations: probe.mutations.get(),
        live_at_mutation: probe.live_at_mutation.borrow().clone(),
        after: Ok(()),
    };
    report.after = probe.blind_delete(CfId::StatIndexEntryCount, LogicalValue::Bytes(&[0; 8]));
    (result, report)
}

struct Fixture {
    owned: OwnedTemporaryDatabase<Database>,
    job: IndexJobId,
}

/// A generation being cleaned up with three well-formed entries and `planted` extra raw rows,
/// each given as the bytes following the 8-byte generation prefix.
fn dropping(tag: &str, planted: &[&[u8]]) -> Fixture {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut job = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        db.create_index(LABEL, PROP)?;
        let (index, generation) = db
            .snapshot_read()?
            .index_definition(LABEL.get(), PROP.get())?
            .unwrap();
        job = Some(db.drop_index(LABEL, PROP)?);
        let w = db.begin_write()?;
        for (node, name) in [(1u64, "alpha"), (2, "beta"), (3, "gamma")] {
            let order_key = crate::order_key::encode(&Value::Str(name.to_owned())).unwrap();
            assert!(order_key[0] != 0x00 && order_key[0] != 0xFF);
            w.prop_index_insert(index, generation, &order_key, NodeId(node))?;
        }
        w.commit()?;
        drop(db);
        let prefix = crate::tables::k_gen(index.get(), generation.get());
        let rows: Vec<_> = planted
            .iter()
            .map(|rest| (CfId::PropIndex, [&prefix[..], rest].concat(), Vec::new()))
            .collect();
        crate::kv::plant_rows_for_test(path, &rows);
        Database::open(path)
    })
    .unwrap();
    Fixture {
        owned,
        job: job.unwrap(),
    }
}

/// A generation being built over five nodes that carry the property.
fn building(tag: &str) -> Fixture {
    building_with(tag, &[])
}

/// [`building`] with `planted` extra raw `label_index` keys.
fn building_with(tag: &str, planted: &[Vec<u8>]) -> Fixture {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut job = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for i in 0..5i64 {
            let mut props = PropMap::new();
            props.insert(PROP, Value::Int(i));
            db.create_node(vec![LABEL], props)?;
        }
        job = Some(db.create_index(LABEL, PROP)?);
        if planted.is_empty() {
            return Ok::<Database, StorageError>(db);
        }
        drop(db);
        let rows: Vec<_> = planted
            .iter()
            .map(|key| (CfId::LabelIndex, key.clone(), Vec::new()))
            .collect();
        crate::kv::plant_rows_for_test(path, &rows);
        Database::open(path)
    })
    .unwrap();
    Fixture {
        owned,
        job: job.unwrap(),
    }
}

#[test]
fn a_key_under_sixteen_bytes_refuses_corrupt_instead_of_panicking() {
    for len in [8usize, 12, 15] {
        let tail = vec![0xFF; len - 8];
        let f = dropping(&format!("short-raw-{len}"), &[&tail]);
        let db = f.owned.handle();
        // The 8-byte key (the bare prefix) sorts first and is met as an entry at either size. At
        // size 3 the 12- and 15-byte keys sort after the well-formed entries, so they are only the
        // scan's lookahead; they must still refuse.
        for size in [100u64, 3] {
            let (rows, seq, refused) = (
                db.store_rows_for_test().unwrap(),
                db.commit_seq().unwrap(),
                db.refused_writes_for_test(),
            );
            let error = db.run_index_job_segment(f.job, size).unwrap_err();
            assert!(
                matches!(error, StorageError::Corrupt(_)),
                "{len}/{size}: {error:?}"
            );
            assert_eq!(error.code(), grax_core::ErrorCode::Corruption);
            assert_eq!(db.store_rows_for_test().unwrap(), rows, "{len}/{size}");
            assert_eq!(db.commit_seq().unwrap(), seq);
            assert_eq!(db.refused_writes_for_test(), refused);
            drop(db.begin_write().unwrap());
        }
    }
}

#[test]
fn a_malformed_key_sorting_last_is_refused_before_any_removal() {
    let f = dropping("short-before-removal", &[&[0xFF; 4]]);
    let (result, report) = probed(f.owned.handle(), f.job, true, 100, None);
    assert!(
        matches!(result, Err(StorageError::Corrupt(_))),
        "{result:?}"
    );
    assert_eq!(
        report.mutations, 0,
        "well-formed entries ahead of the bad key"
    );
    assert_eq!(report.live_at_return, 0);
    assert_eq!(report.opened, 1);
}

#[test]
fn the_drop_scan_is_released_before_the_first_mutation_on_exhaustion() {
    let f = dropping("drop-scan-exhausted", &[]);
    let db = f.owned.handle();
    let refused = db.refused_writes_for_test();
    let (result, report) = probed(db, f.job, true, 100, None);
    assert_eq!(result.unwrap(), SegmentOutcome::Completed);
    // Counted, then collected: two traversals of the list's own family, both released before the
    // first mutation.
    assert_eq!(report.scans, 2);
    // Three removals with their value count and two statistic updates each, the catalog and two
    // statistic removals, and the job row.
    assert_eq!(report.mutations, 16);
    assert!(report.live_at_mutation.iter().all(|live| *live == 0));
    assert_eq!(report.live_at_return, 0);
    assert!(report.after.is_ok());
    assert_eq!(db.refused_writes_for_test(), refused);
}

#[test]
fn the_drop_scan_is_released_before_the_first_mutation_on_a_forced_scan_error() {
    let f = dropping("drop-scan-error", &[]);
    let db = f.owned.handle();
    let refused = db.refused_writes_for_test();
    let (result, report) = probed(db, f.job, true, 100, Some(1));
    assert!(
        matches!(&result, Err(StorageError::Corrupt(text)) if text == "forced scan error"),
        "{result:?}"
    );
    assert!(!crate::db::is_job_error(result.as_ref().unwrap_err()));
    assert_eq!(report.opened, 1);
    assert_eq!(report.mutations, 0);
    assert_eq!(report.live_at_return, 0);
    assert!(report.after.is_ok(), "the released batch accepts a write");
    assert_eq!(db.refused_writes_for_test(), refused);
}

#[test]
fn a_malformed_label_key_met_only_as_lookahead_refuses_the_backfill_segment() {
    // Eleven bytes, sorting after every node, so it is the lookahead of a segment that takes
    // exactly the five nodes.
    let bad = crate::tables::k_label(LABEL.get(), u64::MAX)[..11].to_vec();
    for size in [5u64, 100] {
        let f = building_with(
            &format!("label-lookahead-{size}"),
            std::slice::from_ref(&bad),
        );
        let (result, report) = probed(f.owned.handle(), f.job, false, size, None);
        assert!(
            matches!(result, Err(StorageError::Corrupt(_))),
            "{size}: {result:?}"
        );
        assert_eq!((report.mutations, report.live_at_return), (0, 0));
    }
}

#[test]
fn the_backfill_scan_is_released_before_the_first_mutation_on_exhaustion() {
    let f = building("backfill-scan-exhausted");
    let db = f.owned.handle();
    let refused = db.refused_writes_for_test();
    let (result, report) = probed(db, f.job, false, 100, None);
    assert_eq!(result.unwrap(), SegmentOutcome::Completed);
    // Counted, then collected: two traversals of the list's own family, both released before the
    // first mutation.
    assert_eq!(report.scans, 2);
    // Five insertions with their value count and two statistic updates each, then the catalog and
    // job rows.
    assert_eq!(report.mutations, 22);
    assert!(report.live_at_mutation.iter().all(|live| *live == 0));
    assert_eq!(report.live_at_return, 0);
    assert!(report.after.is_ok());
    assert_eq!(db.refused_writes_for_test(), refused);
}

#[test]
fn the_backfill_scan_is_released_before_the_first_mutation_on_a_forced_scan_error() {
    let f = building("backfill-scan-error");
    let db = f.owned.handle();
    let refused = db.refused_writes_for_test();
    let (result, report) = probed(db, f.job, false, 100, Some(1));
    assert!(
        matches!(&result, Err(StorageError::Corrupt(text)) if text == "forced scan error"),
        "{result:?}"
    );
    assert!(!crate::db::is_job_error(result.as_ref().unwrap_err()));
    assert_eq!(report.opened, 1);
    assert_eq!(report.mutations, 0);
    assert_eq!(report.live_at_return, 0);
    assert!(report.after.is_ok());
    assert_eq!(db.refused_writes_for_test(), refused);
}

#[test]
fn the_probe_records_the_cursors_live_at_a_write() {
    let f = dropping("probe-self-test", &[]);
    let w = f
        .owned
        .handle()
        .begin_maintenance_write_maybe_controlled(None)
        .unwrap();
    let mut tables = w.session().mutation_batch().unwrap();
    let probe = Probe {
        inner: &mut tables,
        live: Cell::new(0),
        opened: Cell::new(0),
        scanned: CfId::PropIndex,
        scans: Cell::new(0),
        scans_before_writes: Cell::new(0),
        fail_at: Cell::new(None),
        mutations: Cell::new(0),
        live_at_mutation: RefCell::new(Vec::new()),
        events: RefCell::default(),
    };
    let cursor = probe
        .traverse(CfId::PropIndex, TraversalBounds::UNBOUNDED)
        .unwrap();
    probe.note();
    drop(cursor);
    probe.note();
    assert_eq!(*probe.live_at_mutation.borrow(), vec![1, 0]);
    assert_eq!((probe.opened.get(), probe.live.get()), (1, 0));
}

#[test]
fn entry_costs_stay_inside_the_constants_segment_sizing_relies_on() {
    use super::segment_budget::{PROP_INDEX_ENTRY_FIXED_BYTES, PROP_INDEX_ENTRY_MAX_MUTATIONS};

    let f = dropping("entry-costs", &[]);
    let w = f
        .owned
        .handle()
        .begin_maintenance_write_maybe_controlled(None)
        .unwrap();
    let mut tables = w.session().mutation_batch().unwrap();
    let enc = order_key::encode(&Value::Int(1)).unwrap();
    let key = (8 + enc.len() + 8) as u64;
    let cost = |c: WriteCost| (c.mutations, c.bytes);

    let first = batch_apply_prop_index_insert(&mut tables, 900, 1, &enc, 1).unwrap();
    let repeat = batch_apply_prop_index_insert(&mut tables, 900, 1, &enc, 2).unwrap();
    assert_eq!(
        cost(first),
        (
            PROP_INDEX_ENTRY_MAX_MUTATIONS,
            2 * key + PROP_INDEX_ENTRY_FIXED_BYTES
        )
    );
    assert_eq!(cost(repeat), (3, 2 * key + 8));

    let mut remove =
        |node| batch_apply_prop_index_remove(&mut tables, 900, 1, &enc, node, Removal::Write);
    let (gone, last) = (remove(2).unwrap(), remove(1).unwrap());
    assert_eq!(cost(gone), (3, 2 * key + 8));
    assert_eq!(
        cost(last),
        (
            PROP_INDEX_ENTRY_MAX_MUTATIONS,
            2 * key + PROP_INDEX_ENTRY_FIXED_BYTES
        )
    );
}

/// The job record and active catalog row of `job`, read before the mutation batch opens.
fn active(
    session: &SelectedWriteSession<'_>,
    job: IndexJobId,
    cleanup: bool,
) -> (JobRecord, CatalogRow) {
    let view = IndexJobRead::new(session.local_read());
    let record = view.index_job(job.get()).unwrap().unwrap();
    let row = if cleanup {
        drop_segment_active_row(&view, job.get(), &record)
    } else {
        create_segment_active_row(&view, job.get(), &record)
    }
    .unwrap()
    .unwrap();
    (record, row)
}

/// The reserves of each way the segment can end: recording progress, then (cleanup only) finishing.
fn reserves_of(db: &Database, job: IndexJobId, cleanup: bool) -> Vec<(u64, u64)> {
    let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
    let (record, row) = active(w.session(), job, cleanup);
    let costs = if cleanup {
        let (recording, finishing) = drop_segment_routes(&row, &record).unwrap();
        vec![recording, finishing]
    } else {
        vec![create_segment_reserve(&row, &record).unwrap()]
    };
    costs.iter().map(|c| (c.mutations, c.bytes)).collect()
}

/// Runs one sized segment under `limits` and rolls it back; returns its outcome and accounting.
fn run_sized(
    db: &Database,
    job: IndexJobId,
    cleanup: bool,
    limits: WriteLimits,
) -> (SegmentOutcome, (u64, u64)) {
    let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
    let session = w.session();
    let (record, row) = active(session, job, cleanup);
    let mut tables = session.mutation_batch().unwrap();
    let mut budget = SegmentBudget::sized(limits);
    let outcome = if cleanup {
        let positions = ResumePositions::default();
        let mut resume = Resume::new(&positions);
        run_drop_segment(
            &mut tables,
            &row,
            job.get(),
            &record,
            512,
            &mut budget,
            &mut resume,
        )
    } else {
        run_create_segment(&mut tables, &row, job.get(), &record, 512, &mut budget)
    }
    .unwrap();
    (outcome, budget.totals())
}

#[test]
fn the_reserve_covers_every_bookkeeping_write_a_segment_can_end_with() {
    let sum = |costs: &[WriteCost]| {
        costs
            .iter()
            .fold((0, 0), |(m, b), c| (m + c.mutations, b + c.bytes))
    };
    for cleanup in [true, false] {
        let f = if cleanup {
            dropping("reserve-drop", &[])
        } else {
            building("reserve-build")
        };
        let db = f.owned.handle();
        let reserves = reserves_of(db, f.job, cleanup);
        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let (record, row) = active(w.session(), f.job, cleanup);
        let mut tables = w.session().mutation_batch().unwrap();
        let (index, generation) = (record.index_id.get(), record.generation.get());
        let catalog = |state, error: Option<String>| CatalogRow {
            state,
            error,
            watermark: Some(4),
            job_id: row.job_id,
        };
        let job_with = |status, error: Option<String>| JobRecord {
            status,
            error,
            progress: Some(4),
            ..record.clone()
        };
        let mut endings = Vec::new();
        if cleanup {
            let progress = [
                batch_apply_set_index_catalog(
                    &mut tables,
                    index,
                    generation,
                    &catalog(IndexState::Dropping, row.error.clone()),
                )
                .unwrap(),
                batch_apply_set_index_job(
                    &mut tables,
                    f.job.get(),
                    &job_with(JobStatus::Dropping, None),
                )
                .unwrap(),
            ];
            let terminal = [
                batch_remove_index_catalog(&mut tables, index, generation).unwrap(),
                batch_remove_index_stats(&mut tables, index, generation).unwrap(),
                batch_apply_set_index_job(
                    &mut tables,
                    f.job.get(),
                    &job_with(JobStatus::Removed, None),
                )
                .unwrap(),
            ];
            endings.extend([(0, sum(&progress)), (1, sum(&terminal))]);
        } else {
            let failure = order_key::encode(&Value::Map(Default::default())).unwrap_err();
            let error = Some(format!("node {}: {failure}", u64::MAX));
            for (state, status, error) in [
                (IndexState::Building, JobStatus::Building, None),
                (IndexState::Online, JobStatus::Online, None),
                (IndexState::Failed, JobStatus::Failed, error),
            ] {
                let rows = [
                    batch_apply_set_index_catalog(
                        &mut tables,
                        index,
                        generation,
                        &catalog(state, error.clone()),
                    )
                    .unwrap(),
                    batch_apply_set_index_job(&mut tables, f.job.get(), &job_with(status, error))
                        .unwrap(),
                ];
                endings.push((0, sum(&rows)));
            }
        }
        for (route, (mutations, bytes)) in endings {
            let (reserve_mutations, reserve_bytes) = reserves[route];
            assert!(
                mutations <= reserve_mutations,
                "cleanup={cleanup}: {mutations}"
            );
            assert!(
                bytes <= reserve_bytes,
                "cleanup={cleanup}: {bytes} > {reserve_bytes}"
            );
        }
    }
}

#[test]
fn the_byte_room_holds_exactly_the_entries_that_provably_fit() {
    // The entry and its value's count, as long, and the two statistics.
    let entry = |value: Value| 2 * (8 + order_key::encode(&value).unwrap().len() as u64 + 8) + 16;
    for cleanup in [true, false] {
        // The first two entries in the order each segment takes them.
        let two = if cleanup {
            entry(Value::Str("alpha".into())) + entry(Value::Str("beta".into()))
        } else {
            entry(Value::Int(0)) + entry(Value::Int(1))
        };
        let f = if cleanup {
            dropping("boundary-drop", &[])
        } else {
            building("boundary-build")
        };
        let db = f.owned.handle();
        // Two entries followed by a third leave the segment recording progress.
        let reserve = reserves_of(db, f.job, cleanup)[0].1;
        let at = |bytes| {
            let limits = WriteLimits {
                max_write_bytes: bytes,
                ..WriteLimits::default()
            };
            let (outcome, (mutations, used)) = run_sized(db, f.job, cleanup, limits);
            assert_eq!(outcome, SegmentOutcome::Progressed, "cleanup={cleanup}");
            assert!(used <= bytes, "cleanup={cleanup}: {used} > {bytes}");
            (mutations - 2) / 4
        };
        assert_eq!(
            at(reserve + two),
            2,
            "cleanup={cleanup}: the exact fit of two entries"
        );
        assert_eq!(
            at(reserve + two - 1),
            1,
            "cleanup={cleanup}: one byte below"
        );
    }
}

#[test]
fn going_online_costs_the_same_as_recording_progress() {
    // A backfill segment that can record its progress can always also finish, so only cleanup
    // needs its closing writes split off.
    let f = building("online-cost");
    let w = f
        .owned
        .handle()
        .begin_maintenance_write_maybe_controlled(None)
        .unwrap();
    let (record, row) = active(w.session(), f.job, false);
    let mut tables = w.session().mutation_batch().unwrap();
    let mut cost = |state, status| {
        let catalog = CatalogRow {
            state,
            error: None,
            watermark: Some(4),
            job_id: row.job_id,
        };
        let job = JobRecord {
            status,
            progress: Some(4),
            ..record.clone()
        };
        let a = batch_apply_set_index_catalog(&mut tables, 1, 1, &catalog).unwrap();
        let b = batch_apply_set_index_job(&mut tables, f.job.get(), &job).unwrap();
        (a.mutations + b.mutations, a.bytes + b.bytes)
    };
    assert_eq!(
        cost(IndexState::Online, JobStatus::Online),
        cost(IndexState::Building, JobStatus::Building)
    );
}

#[test]
fn choosing_the_affordable_prefix_of_a_huge_batch_is_linear() {
    // Distinct values, a batch far past what fits, a tight mutation cap: a selection that
    // re-priced every shorter prefix would take minutes.
    let keys: Vec<Vec<u8>> = (0..200_000u64)
        .map(|i| k_prop_index(1, 1, &i.to_be_bytes(), i))
        .collect();
    let mut recording = WriteCost::default();
    recording.add(2, 100);
    let budget = SegmentBudget::sized(WriteLimits {
        max_write_mutations: 4 * 100_000 + 2,
        ..WriteLimits::default()
    });
    let started = std::time::Instant::now();
    let keep = affordable_prefix(&keys, u64::MAX, recording, &budget).unwrap();
    assert_eq!(keep, 100_000);
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}
