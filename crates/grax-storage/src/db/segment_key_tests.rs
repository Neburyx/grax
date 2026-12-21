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

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);

struct Probe<'a, B: MutationBatch> {
    inner: &'a mut B,
    live: Cell<usize>,
    opened: Cell<usize>,
    fail_at: Cell<Option<usize>>,
    mutations: Cell<usize>,
    live_at_mutation: RefCell<Vec<usize>>,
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
        let inner = (*self.inner).traverse(family, bounds)?;
        self.live.set(self.live.get() + 1);
        self.opened.set(self.opened.get() + 1);
        Ok(ProbeCursor {
            inner,
            live: &self.live,
            calls: 0,
            fail_at: self.fail_at.get(),
        })
    }
}

impl<B: MutationBatch> Probe<'_, B> {
    fn note(&self) {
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
        self.inner.blind_put(family, key, value)
    }

    fn blind_delete(&mut self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError> {
        self.note();
        self.inner.blind_delete(family, key)
    }

    fn put_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.note();
        self.inner.put_with_prior(family, key, value)
    }

    fn delete_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.note();
        self.inner.delete_with_prior(family, key)
    }
}

struct Report {
    opened: usize,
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
        fail_at: Cell::new(fail_at),
        mutations: Cell::new(0),
        live_at_mutation: RefCell::new(Vec::new()),
    };
    let mut budget = SegmentBudget::new(w.limits);
    let result = if cleanup {
        run_drop_segment(&mut probe, &row, job.get(), &record, size, &mut budget)
    } else {
        run_create_segment(&mut probe, &row, job.get(), &record, size, &mut budget)
    };
    let mut report = Report {
        opened: probe.opened.get(),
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
        Ok::<Database, StorageError>(db)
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
    assert!(report.opened >= 1);
    // Three removals with their two statistic updates each, the catalog and two statistic removals,
    // and the job row.
    assert_eq!(report.mutations, 13);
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
    assert_eq!(report.opened, 1);
    assert_eq!(report.mutations, 0);
    assert_eq!(report.live_at_return, 0);
    assert!(report.after.is_ok(), "the released batch accepts a write");
    assert_eq!(db.refused_writes_for_test(), refused);
}

#[test]
fn the_backfill_scan_is_released_before_the_first_mutation_on_exhaustion() {
    let f = building("backfill-scan-exhausted");
    let db = f.owned.handle();
    let refused = db.refused_writes_for_test();
    let (result, report) = probed(db, f.job, false, 100, None);
    assert_eq!(result.unwrap(), SegmentOutcome::Completed);
    assert!(report.opened >= 1);
    // Five insertions with their two statistic updates each, then the catalog and job rows.
    assert_eq!(report.mutations, 17);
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
        fail_at: Cell::new(None),
        mutations: Cell::new(0),
        live_at_mutation: RefCell::new(Vec::new()),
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
    use super::segment_budget::PROP_INDEX_ENTRY_MAX_MUTATIONS;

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
    assert_eq!(cost(first), (PROP_INDEX_ENTRY_MAX_MUTATIONS, key + 16));
    assert_eq!(cost(repeat), (2, key + 8));

    let gone = batch_apply_prop_index_remove(&mut tables, 900, 1, &enc, 2).unwrap();
    let last = batch_apply_prop_index_remove(&mut tables, 900, 1, &enc, 1).unwrap();
    assert_eq!(cost(gone), (2, key + 8));
    assert_eq!(cost(last), (PROP_INDEX_ENTRY_MAX_MUTATIONS, key + 16));
}
