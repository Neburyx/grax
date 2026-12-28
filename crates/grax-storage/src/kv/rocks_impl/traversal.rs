//! The transaction-local borrowing cursor shared by the mutation batch and the local read, and the
//! family sets each of them may traverse.

#[cfg(any(test, feature = "fault-injection"))]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(any(test, feature = "fault-injection"))]
use std::sync::Arc;
use std::{cell::Cell, marker::PhantomData, ops::Bound, rc::Rc};

use rocksdb::{AsColumnFamilyRef, DBAccess, DBRawIteratorWithThreadMode, ReadOptions};

use crate::{
    kv::{
        codec::Codec,
        family::CfId,
        latch::ReaderLatch,
        traversal::{BorrowingCursor, TraversalBound, TraversalBounds, TraversalEntry},
    },
    StorageError,
};

use super::{codec_error, definitions::NativeTxn, status::Site};

/// The batch can traverse these, and only these; the four extended ones are absent from a
/// core-only batch.
pub(super) fn batch_traversal_supported(family: CfId) -> bool {
    matches!(
        family,
        CfId::OutAdj
            | CfId::InAdj
            | CfId::LabelIndex
            | CfId::Nodes
            | CfId::PropIndex
            | CfId::IndexCatalog
            | CfId::IndexJobs
    )
}

pub(super) fn local_traversal_supported(family: CfId) -> bool {
    matches!(
        family,
        CfId::OutAdj
            | CfId::InAdj
            | CfId::LabelIndex
            | CfId::Nodes
            | CfId::PropIndex
            | CfId::OutPair
            | CfId::Degree
            | CfId::SelfLoopDegree
    )
}

pub(super) fn unsupported_borrowing_family(family: CfId) -> StorageError {
    StorageError::Codec(format!(
        "borrowing traversal is unsupported for family {}",
        family.descriptor().name
    ))
}

/// Key bytes of one endpoint, through the family's own key codec, so a wrong logical kind or
/// width is the same codec error a point read reports.
fn encode_bound(family: CfId, bound: TraversalBound<'_>) -> Result<Bound<Vec<u8>>, StorageError> {
    let encode = |value| {
        family
            .descriptor()
            .key
            .encode(value)
            .map(|encoded| encoded.as_bytes().to_vec())
            .map_err(codec_error)
    };
    match bound {
        TraversalBound::Included(value) => encode(value).map(Bound::Included),
        TraversalBound::Excluded(value) => encode(value).map(Bound::Excluded),
        TraversalBound::Unbounded => Ok(Bound::Unbounded),
    }
}

/// How many cursors, and how many point reads whose bytes are handed to a callback, are alive on
/// one write session. A pending row's key and value are slices into the transaction's own write
/// buffer, and the engine does not allow that buffer to change while they can be observed, so
/// every write path first checks that this is zero. The session is `!Sync`, so a `Cell` suffices.
#[derive(Default)]
pub(super) struct LiveReads {
    count: Cell<usize>,
    /// Refusals on this session, shared with its owner so a test can read them after the session
    /// is gone.
    #[cfg(any(test, feature = "fault-injection"))]
    refused: Arc<AtomicU64>,
}

impl LiveReads {
    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) fn counting(refused: Arc<AtomicU64>) -> Self {
        Self {
            count: Cell::default(),
            refused,
        }
    }

    pub(super) fn enter(&self) -> LiveRead<'_> {
        self.count.set(self.count.get() + 1);
        LiveRead(self)
    }

    /// The refusal is an I/O error, the class callers saw before this engine.
    pub(super) fn refuse_write(&self) -> Result<(), StorageError> {
        if self.count.get() == 0 {
            Ok(())
        } else {
            #[cfg(any(test, feature = "fault-injection"))]
            self.refused.fetch_add(1, Ordering::Relaxed);
            Err(StorageError::Io(
                "write refused: a cursor or read is still live on this write session".to_owned(),
            ))
        }
    }

    #[cfg(test)]
    pub(super) fn count(&self) -> usize {
        self.count.get()
    }
}

/// One live read; released when dropped.
pub(super) struct LiveRead<'a>(&'a LiveReads);

impl Drop for LiveRead<'_> {
    fn drop(&mut self) {
        self.0.count.set(self.0.count.get() - 1);
    }
}

enum Position {
    Start(Bound<Vec<u8>>),
    Running,
    Done,
}

/// Where one forward scan is and where it stops, driven one entry at a time over any raw
/// iterator. It enforces the start itself. It enforces the end too, until [`Self::bound_engine`]
/// hands the end to the engine; from then on only that iterator's bound does.
pub(super) struct Scan {
    #[cfg(test)]
    family: CfId,
    position: Position,
    end: Bound<Vec<u8>>,
    unit_values: bool,
    /// The removed records one move of the iterator may pass over, 0 for any number.
    pub(super) skip_limit: u64,
    /// Where a failure of the iterator is recorded: the scan has no owner to reach it through.
    latch: ReaderLatch,
}

impl Scan {
    pub(super) fn new(
        family: CfId,
        bounds: TraversalBounds<'_>,
        latch: ReaderLatch,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            latch,
            #[cfg(test)]
            family,
            position: Position::Start(encode_bound(family, bounds.start)?),
            end: encode_bound(family, bounds.end)?,
            unit_values: family.descriptor().value == Codec::Unit,
            skip_limit: 0,
        })
    }

    /// Moves the end into `options` as the engine's exclusive iterate bound, so that the engine
    /// does not walk the removed entries past it in search of the next live key, and the end is
    /// held once. The scan keeps no end after this: it must be driven over an iterator opened
    /// with these options. Keys order bytewise, so no key lies between an included end and that
    /// end followed by a zero byte.
    pub(super) fn bound_engine(&mut self, options: &mut ReadOptions) {
        options.set_max_skippable_internal_keys(self.skip_limit);
        match std::mem::replace(&mut self.end, Bound::Unbounded) {
            Bound::Included(mut end) => {
                end.reserve_exact(1);
                end.push(0);
                options.set_iterate_upper_bound(end);
            }
            Bound::Excluded(end) => options.set_iterate_upper_bound(end),
            Bound::Unbounded => {}
        }
    }

    pub(super) fn step<'i, D: DBAccess>(
        &mut self,
        iter: &'i mut DBRawIteratorWithThreadMode<'_, D>,
    ) -> Result<Option<TraversalEntry<'i>>, StorageError> {
        if self.advance(iter)? {
            Ok(Some(self.current(iter)))
        } else {
            Ok(None)
        }
    }

    /// Moves to the next in-range entry. `Ok(true)` means the iterator is valid and
    /// [`Self::current`] may be read; `Ok(false)` and `Err` leave the scan finished.
    pub(super) fn advance<D: DBAccess>(
        &mut self,
        iter: &mut DBRawIteratorWithThreadMode<'_, D>,
    ) -> Result<bool, StorageError> {
        #[cfg(test)]
        if let Err(error) = crate::kv::read_fault::check(self.family) {
            self.position = Position::Done;
            return Err(error);
        }
        if let Err(error) = self.latch.forced_read() {
            self.position = Position::Done;
            return Err(error);
        }
        match std::mem::replace(&mut self.position, Position::Running) {
            Position::Done => {
                self.position = Position::Done;
                return Ok(false);
            }
            Position::Running => iter.next(),
            Position::Start(Bound::Unbounded) => iter.seek_to_first(),
            Position::Start(Bound::Included(key)) => iter.seek(&key),
            Position::Start(Bound::Excluded(key)) => {
                iter.seek(&key);
                if iter.key() == Some(key.as_slice()) {
                    iter.next();
                }
            }
        }
        if !iter.valid() {
            self.position = Position::Done;
            iter.status()
                .map_err(|error| self.latch.engine_status(&error, Site::Read))?;
            return Ok(false);
        }
        if !self.within_end(iter) {
            self.position = Position::Done;
            return Ok(false);
        }
        Ok(true)
    }

    /// The entry [`Self::advance`] positioned on.
    pub(super) fn current<'i, D: DBAccess>(
        &self,
        iter: &'i DBRawIteratorWithThreadMode<'_, D>,
    ) -> TraversalEntry<'i> {
        let (key, value) = iter
            .item()
            .expect("advance reported a valid in-range entry");
        TraversalEntry::new(key, if self.unit_values { &[] } else { value })
    }

    /// Ends the scan for good and frees an end it still owns.
    pub(super) fn finish(&mut self) {
        self.position = Position::Done;
        self.end = Bound::Unbounded;
    }

    fn within_end<D: DBAccess>(&self, iter: &DBRawIteratorWithThreadMode<'_, D>) -> bool {
        iter.key().is_some_and(|key| match &self.end {
            Bound::Included(end) => key <= end.as_slice(),
            Bound::Excluded(end) => key < end.as_slice(),
            Bound::Unbounded => true,
        })
    }
}

/// A forward cursor over one family inside one live transaction. Pending writes of that
/// transaction are part of what it yields. It borrows the transaction, never leaves the
/// transaction's thread, and while it is alive the session refuses every write.
pub(crate) struct RocksBorrowingTraversal<'a> {
    iter: DBRawIteratorWithThreadMode<'a, NativeTxn<'a>>,
    scan: Scan,
    _live: LiveRead<'a>,
    _not_send: PhantomData<Rc<()>>,
}

impl<'a> RocksBorrowingTraversal<'a> {
    pub(super) fn open(
        txn: &'a NativeTxn<'a>,
        live: &'a LiveReads,
        handle: &impl AsColumnFamilyRef,
        mut scan: Scan,
    ) -> Self {
        let mut options = ReadOptions::default();
        scan.bound_engine(&mut options);
        Self {
            iter: txn.raw_iterator_cf_opt(handle, options),
            scan,
            _live: live.enter(),
            _not_send: PhantomData,
        }
    }

    pub(crate) fn next_decoded<T>(
        &mut self,
        decode: impl FnOnce(TraversalEntry<'_>) -> Result<T, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        self.next_entry()?.map(decode).transpose()
    }
}

impl BorrowingCursor for RocksBorrowingTraversal<'_> {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError> {
        self.scan.step(&mut self.iter)
    }
}

#[cfg(test)]
mod bound_tests;

#[cfg(test)]
mod tests {
    use crate::kv::owner::DatabaseOwner;
    use crate::{
        kv::{
            batch::MutationBatch,
            codec::LogicalValue,
            point::PointRead,
            traversal::{BorrowingTraversal, SnapshotTraversal},
            write::WriteSession,
        },
        tables,
    };

    use super::super::{
        fixtures::{
            assert_codec, assert_not_impl, case_bounds, collect_owned, commit_puts,
            damaged_nodes_store, fresh_owner, ranges_over, reopen, samples, stored_rows,
            write_all_samples, Owned, RangeCase, BATCH_EXTENDED, BATCH_TRAVERSAL, LOCAL_TRAVERSAL,
        },
        scratch::ScratchDir,
    };
    use super::*;

    type Rows = Vec<(Vec<u8>, Vec<u8>)>;
    type Endpoints<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

    fn collect(cursor: &mut impl BorrowingCursor) -> Rows {
        let mut rows = Vec::new();
        while let Some(entry) = cursor.next_entry().unwrap() {
            rows.push((entry.key().to_vec(), entry.value().to_vec()));
        }
        rows
    }

    fn keys(rows: Rows) -> Vec<Vec<u8>> {
        rows.into_iter().map(|(key, _)| key).collect()
    }

    fn bound(bound: Bound<&[u8]>) -> TraversalBound<'_> {
        match bound {
            Bound::Included(value) => TraversalBound::Included(LogicalValue::Bytes(value)),
            Bound::Excluded(value) => TraversalBound::Excluded(LogicalValue::Bytes(value)),
            Bound::Unbounded => TraversalBound::Unbounded,
        }
    }

    fn range<'a>(start: Bound<&'a [u8]>, end: Bound<&'a [u8]>) -> TraversalBounds<'a> {
        TraversalBounds {
            start: bound(start),
            end: bound(end),
        }
    }

    fn inclusive<'a>(low: &'a [u8], high: &'a [u8]) -> TraversalBounds<'a> {
        range(Bound::Included(low), Bound::Included(high))
    }

    fn unsupported_text(family: CfId) -> String {
        format!(
            "borrowing traversal is unsupported for family {}",
            family.descriptor().name
        )
    }

    #[test]
    fn local_traversal_supports_exactly_eight_families_with_their_stored_shape() {
        assert_eq!(LOCAL_TRAVERSAL.len(), 8);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let session = owner.begin_write().unwrap();
        let read = session.local_read();
        for sample in samples() {
            let result = read.borrowing_traversal(sample.family, TraversalBounds::UNBOUNDED);
            if LOCAL_TRAVERSAL.contains(&sample.family) {
                assert_eq!(
                    collect(&mut result.unwrap()),
                    vec![(sample.raw_key.clone(), sample.raw_value.clone())],
                    "{:?}",
                    sample.family
                );
            } else {
                assert_codec(result, &unsupported_text(sample.family));
            }
        }
        assert_codec(
            read.borrowing_traversal(
                CfId::Meta,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U64(1)),
                    end: TraversalBound::Unbounded,
                },
            ),
            &unsupported_text(CfId::Meta),
        );
    }

    #[test]
    fn batch_traversal_supports_exactly_seven_families_and_core_only_drops_four() {
        assert_eq!(BATCH_TRAVERSAL.len(), 7);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let session = owner.begin_write().unwrap();

        let full = session.mutation_batch().unwrap();
        for sample in samples() {
            let result = full.traverse(sample.family, TraversalBounds::UNBOUNDED);
            if BATCH_TRAVERSAL.contains(&sample.family) {
                assert_eq!(
                    collect(&mut result.unwrap()),
                    vec![(sample.raw_key.clone(), sample.raw_value.clone())],
                    "{:?}",
                    sample.family
                );
            } else {
                assert_codec(result, &unsupported_text(sample.family));
            }
        }
        drop(full);

        let core = session.mutation_batch_core_only().unwrap();
        for sample in samples() {
            let result = core.traverse(sample.family, TraversalBounds::UNBOUNDED);
            let family = sample.family;
            if !BATCH_TRAVERSAL.contains(&family) {
                assert_codec(result, &unsupported_text(family));
            } else if BATCH_EXTENDED.contains(&family) {
                assert_codec(
                    result,
                    &format!(
                        "mutation batch family {family:?} is outside the neutral mutation-batch boundary"
                    ),
                );
            } else {
                assert_eq!(collect(&mut result.unwrap()).len(), 1, "{family:?}");
            }
        }
    }

    #[test]
    fn traversal_endpoint_matrix_matches_the_expected_ranges() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let stored: [&[u8]; 3] = [b"a", b"b", b"c"];
        commit_puts(
            &owner,
            &stored
                .iter()
                .map(|key| (CfId::PropIndex, Owned::Bytes(key.to_vec()), Owned::Unit))
                .collect::<Vec<_>>(),
        );

        use Bound::{Excluded as Ex, Included as In, Unbounded as Un};
        let cases: [Endpoints<'_>; 12] = [
            (In(b"a"), In(b"c")),
            (Ex(b"a"), In(b"c")),
            (In(b"a"), Ex(b"c")),
            (Ex(b"a"), Ex(b"c")),
            (Un, In(b"b")),
            (Ex(b"b"), Un),
            (Un, Un),
            (In(b"b"), In(b"b")),
            (Ex(b"b"), In(b"b")),
            (In(b"bb"), Ex(b"c")),
            (In(b"c"), In(b"a")),
            (Ex(b"b"), Ex(b"b")),
        ];
        let session = owner.begin_write().unwrap();
        let batch = session.mutation_batch().unwrap();
        for (start, end) in cases {
            let after_start = |key: &[u8]| match start {
                Bound::Included(low) => key >= low,
                Bound::Excluded(low) => key > low,
                Bound::Unbounded => true,
            };
            let before_end = |key: &[u8]| match end {
                Bound::Included(high) => key <= high,
                Bound::Excluded(high) => key < high,
                Bound::Unbounded => true,
            };
            let expected: Vec<Vec<u8>> = stored
                .iter()
                .filter(|key| after_start(key) && before_end(key))
                .map(|key| key.to_vec())
                .collect();
            let mut cursor = batch.traverse(CfId::PropIndex, range(start, end)).unwrap();
            assert_eq!(keys(collect(&mut cursor)), expected, "{start:?} {end:?}");
        }
    }

    #[test]
    fn traversal_observes_pending_inserts_and_deletes() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        commit_puts(
            &owner,
            &[
                (CfId::PropIndex, Owned::Bytes(b"a".to_vec()), Owned::Unit),
                (CfId::PropIndex, Owned::Bytes(b"b".to_vec()), Owned::Unit),
            ],
        );
        let session = owner.begin_write().unwrap();
        let mut batch = session.mutation_batch().unwrap();
        batch
            .blind_delete(CfId::PropIndex, LogicalValue::Bytes(b"a"))
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(b"c"),
                LogicalValue::Unit,
            )
            .unwrap();
        let mut cursor = batch
            .traverse(CfId::PropIndex, inclusive(b"a", b"c"))
            .unwrap();
        assert_eq!(
            keys(collect(&mut cursor)),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        drop(cursor);

        let read = session.local_read();
        let mut cursor = read
            .borrowing_traversal(CfId::PropIndex, inclusive(b"a", b"c"))
            .unwrap();
        assert_eq!(
            keys(collect(&mut cursor)),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
    }

    #[test]
    fn traversal_prefix_ranges_preserve_pending_shapes() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let mut batch = session.mutation_batch().unwrap();

        let out_old = tables::k_out(91, 2, 10);
        let out_keep = tables::k_out(91, 2, 11);
        let out_new = tables::k_out(91, 3, 12);
        let out_other_node = tables::k_out(92, 2, 13);
        let in_old = tables::k_out(92, 4, 20);
        let in_new = tables::k_out(92, 5, 21);
        let label_old = tables::k_label(77, 30);
        let label_new = tables::k_label(77, 31);
        let label_other = tables::k_label(78, 32);

        let mut put = |family, key: &[u8], value| {
            batch
                .blind_put(family, LogicalValue::Bytes(key), value)
                .unwrap();
        };
        put(CfId::OutAdj, &out_old, LogicalValue::U64(100));
        put(CfId::OutAdj, &out_keep, LogicalValue::U64(101));
        put(CfId::OutAdj, &out_other_node, LogicalValue::U64(103));
        put(CfId::InAdj, &in_old, LogicalValue::U64(200));
        put(CfId::LabelIndex, &label_old, LogicalValue::Unit);
        put(CfId::LabelIndex, &label_other, LogicalValue::Unit);
        batch
            .blind_delete(CfId::OutAdj, LogicalValue::Bytes(&out_old))
            .unwrap();
        batch
            .blind_put(
                CfId::OutAdj,
                LogicalValue::Bytes(&out_new),
                LogicalValue::U64(102),
            )
            .unwrap();
        batch
            .blind_delete(CfId::InAdj, LogicalValue::Bytes(&in_old))
            .unwrap();
        batch
            .blind_put(
                CfId::InAdj,
                LogicalValue::Bytes(&in_new),
                LogicalValue::U64(201),
            )
            .unwrap();
        batch
            .blind_delete(CfId::LabelIndex, LogicalValue::Bytes(&label_old))
            .unwrap();
        batch
            .blind_put(
                CfId::LabelIndex,
                LogicalValue::Bytes(&label_new),
                LogicalValue::Unit,
            )
            .unwrap();
        batch
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(90),
                LogicalValue::Bytes(b"old"),
            )
            .unwrap();
        batch
            .blind_delete(CfId::Nodes, LogicalValue::U64(90))
            .unwrap();
        batch
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(91),
                LogicalValue::Bytes(b"new"),
            )
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(b"r-a"),
                LogicalValue::Unit,
            )
            .unwrap();
        batch
            .blind_delete(CfId::PropIndex, LogicalValue::Bytes(b"r-a"))
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(b"r-b"),
                LogicalValue::Unit,
            )
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(b"s-a"),
                LogicalValue::Unit,
            )
            .unwrap();

        fn scan(
            batch: &super::super::batch::RocksMutationBatch<'_>,
            family: CfId,
            bounds: TraversalBounds<'_>,
        ) -> Rows {
            collect(&mut batch.traverse(family, bounds).unwrap())
        }
        assert_eq!(
            scan(
                &batch,
                CfId::OutAdj,
                inclusive(
                    &tables::k_out(91, 0, 0),
                    &tables::k_out(91, u32::MAX, u64::MAX)
                )
            ),
            vec![
                (out_keep.to_vec(), 101u64.to_be_bytes().to_vec()),
                (out_new.to_vec(), 102u64.to_be_bytes().to_vec()),
            ]
        );
        assert_eq!(
            scan(
                &batch,
                CfId::InAdj,
                inclusive(
                    &tables::k_out(92, 0, 0),
                    &tables::k_out(92, u32::MAX, u64::MAX)
                )
            ),
            vec![(in_new.to_vec(), 201u64.to_be_bytes().to_vec())]
        );
        assert_eq!(
            scan(
                &batch,
                CfId::LabelIndex,
                inclusive(&tables::k_label(77, 0), &tables::k_label(77, u64::MAX))
            ),
            vec![(label_new.to_vec(), Vec::new())]
        );
        assert_eq!(
            keys(scan(&batch, CfId::Nodes, TraversalBounds::UNBOUNDED)),
            vec![91u64.to_be_bytes().to_vec()]
        );
        assert_eq!(
            keys(scan(&batch, CfId::PropIndex, inclusive(b"r-", b"r-z"))),
            vec![b"r-b".to_vec()]
        );
    }

    #[test]
    fn integer_keys_traverse_in_numeric_order() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let node_ids = [65_536u64, 1, u64::MAX, 256, 255, 65_535];
        let job_ids = [256u32, u32::MAX, 1, 255];
        let mut rows: Vec<(CfId, Owned, Owned)> = node_ids
            .iter()
            .map(|id| (CfId::Nodes, Owned::U64(*id), Owned::Bytes(b"n".to_vec())))
            .collect();
        rows.extend(job_ids.iter().map(|id| {
            (
                CfId::IndexJobs,
                Owned::U32(*id),
                Owned::Bytes(b"j".to_vec()),
            )
        }));
        commit_puts(&owner, &rows);
        drop(owner);

        let owner = reopen(&dir);
        let session = owner.begin_write().unwrap();
        let ascending = |mut ids: Vec<u64>| {
            ids.sort_unstable();
            ids
        };
        let decode = |keys: Vec<Vec<u8>>| -> Vec<u64> {
            keys.into_iter()
                .map(|key| match key.len() {
                    8 => u64::from_be_bytes(key.try_into().unwrap()),
                    _ => u64::from(u32::from_be_bytes(key.try_into().unwrap())),
                })
                .collect()
        };
        let read = session.local_read();
        let mut nodes = read
            .borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(
            decode(keys(collect(&mut nodes))),
            ascending(node_ids.to_vec())
        );
        drop(nodes);

        let low = 256u64.to_be_bytes();
        let high = 65_536u64.to_be_bytes();
        let mut bounded = read
            .borrowing_traversal(
                CfId::Nodes,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U64(256)),
                    end: TraversalBound::Excluded(LogicalValue::U64(65_536)),
                },
            )
            .unwrap();
        let found = keys(collect(&mut bounded));
        assert_eq!(found, vec![low.to_vec(), 65_535u64.to_be_bytes().to_vec()]);
        assert!(found.iter().all(|key| key.as_slice() < high.as_slice()));
        drop(bounded);

        let batch = session.mutation_batch().unwrap();
        let mut jobs = batch
            .traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(
            decode(keys(collect(&mut jobs))),
            ascending(job_ids.iter().map(|id| u64::from(*id)).collect())
        );
    }

    #[test]
    fn exhausted_cursor_stays_exhausted_and_a_wrong_bound_kind_is_a_codec_error() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        commit_puts(
            &owner,
            &[(CfId::PropIndex, Owned::Bytes(b"a".to_vec()), Owned::Unit)],
        );
        let session = owner.begin_write().unwrap();
        let batch = session.mutation_batch().unwrap();
        let mut cursor = batch
            .traverse(CfId::PropIndex, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(collect(&mut cursor).len(), 1);
        for _ in 0..3 {
            assert!(cursor.next_entry().unwrap().is_none());
        }
        drop(cursor);

        let wrong_kind = TraversalBounds {
            start: TraversalBound::Included(LogicalValue::U64(1)),
            end: TraversalBound::Unbounded,
        };
        assert!(matches!(
            batch.traverse(CfId::PropIndex, wrong_kind),
            Err(StorageError::Codec(_))
        ));
        assert!(matches!(
            session.local_read().borrowing_traversal(
                CfId::Nodes,
                TraversalBounds {
                    start: TraversalBound::Unbounded,
                    end: TraversalBound::Excluded(LogicalValue::Bytes(&[1])),
                }
            ),
            Err(StorageError::Codec(_))
        ));
    }

    #[test]
    fn local_traversal_next_decoded_runs_the_decoder_per_entry() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        commit_puts(
            &owner,
            &[
                (CfId::Nodes, Owned::U64(1), Owned::Bytes(b"one".to_vec())),
                (CfId::Nodes, Owned::U64(2), Owned::Bytes(b"two".to_vec())),
            ],
        );
        let session = owner.begin_write().unwrap();
        let read = session.local_read();
        let mut cursor = read
            .borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let mut decoded = Vec::new();
        while let Some(pair) = cursor
            .next_decoded(|entry| Ok((entry.key().to_vec(), entry.value().to_vec())))
            .unwrap()
        {
            decoded.push(pair);
        }
        assert_eq!(
            decoded,
            vec![
                (1u64.to_be_bytes().to_vec(), b"one".to_vec()),
                (2u64.to_be_bytes().to_vec(), b"two".to_vec()),
            ]
        );

        let mut cursor = read
            .borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let error = cursor
            .next_decoded(|_| -> Result<(), StorageError> {
                Err(StorageError::Io("decode".into()))
            })
            .err()
            .unwrap();
        assert!(matches!(error, StorageError::Io(text) if text == "decode"));
    }

    #[test]
    fn iterator_failure_is_an_error_not_exhaustion() {
        let dir = ScratchDir::new();
        let owner = damaged_nodes_store(&dir);
        let session = owner.begin_write().unwrap();
        let read = session.local_read();
        let mut cursor = read
            .borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        let error = cursor
            .next_entry()
            .err()
            .expect("a damaged block is an error");
        assert!(
            matches!(&error, StorageError::Corrupt(text) if text == "engine-reported corruption at read"),
            "{error:?}"
        );
        assert_eq!(error.code(), grax_core::ErrorCode::Corruption);
        assert_eq!(session.live.count(), 1);
        drop(cursor);
        assert_eq!(session.live.count(), 0);
    }

    fn assert_refused<T>(result: Result<T, StorageError>) {
        let error = result.err().expect("the write is refused");
        assert!(
            matches!(&error, StorageError::Io(text) if text.contains("still live")),
            "{error:?}"
        );
    }

    fn put_node(
        session: &super::super::write::RocksWriteSession<'_>,
        id: u64,
    ) -> Result<(), StorageError> {
        session.blind_put(
            CfId::Nodes,
            LogicalValue::U64(id),
            LogicalValue::Bytes(&[1]),
        )
    }

    #[test]
    fn session_writes_are_refused_while_a_local_cursor_is_live() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        put_node(&session, 1).unwrap();

        let read = session.local_read();
        let mut cursor = read
            .borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(session.live.count(), 1);
        assert_refused(put_node(&session, 2));
        assert_refused(session.blind_delete(CfId::IndexJobs, LogicalValue::U32(1)));
        assert_refused(session.mutation_batch().map(|_| ()));
        assert_refused(session.mutation_batch_core_only().map(|_| ()));
        let entry = cursor.next_entry().unwrap().expect("the pending row");
        assert_eq!(entry.key(), 1u64.to_be_bytes());

        drop(cursor);
        assert_eq!(session.live.count(), 0);
        put_node(&session, 2).unwrap();
        session
            .blind_delete(CfId::IndexJobs, LogicalValue::U32(1))
            .unwrap();
        session.mutation_batch().map(|_| ()).unwrap();
    }

    #[test]
    fn writes_are_refused_while_a_batch_cursor_is_live() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        put_node(&session, 1).unwrap();
        let reader = session.mutation_batch().unwrap();
        let mut writer = session.mutation_batch().unwrap();

        let mut cursor = reader
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(session.live.count(), 1);
        assert_refused(put_node(&session, 2));
        assert_refused(session.mutation_batch().map(|_| ()));
        assert_refused(writer.blind_put(
            CfId::Nodes,
            LogicalValue::U64(2),
            LogicalValue::Bytes(&[1]),
        ));
        assert_refused(writer.blind_delete(CfId::Nodes, LogicalValue::U64(1)));
        assert_refused(writer.put_with_prior(
            CfId::Nodes,
            LogicalValue::U64(1),
            LogicalValue::Bytes(&[2]),
        ));
        assert_refused(writer.delete_with_prior(CfId::Nodes, LogicalValue::U64(1)));
        let entry = cursor.next_entry().unwrap().expect("the pending row");
        assert_eq!(entry.key(), 1u64.to_be_bytes());
        assert!(cursor.next_entry().unwrap().is_none());
        // An exhausted cursor is still alive until it is dropped.
        assert_refused(writer.blind_delete(CfId::Nodes, LogicalValue::U64(1)));

        drop(cursor);
        assert_eq!(session.live.count(), 0);
        writer
            .blind_put(CfId::Nodes, LogicalValue::U64(2), LogicalValue::Bytes(&[1]))
            .unwrap();
        assert!(writer
            .put_with_prior(CfId::Nodes, LogicalValue::U64(1), LogicalValue::Bytes(&[2]))
            .unwrap()
            .is_some());
        assert!(writer
            .delete_with_prior(CfId::Nodes, LogicalValue::U64(2))
            .unwrap()
            .is_some());
        writer
            .blind_delete(CfId::Nodes, LogicalValue::U64(1))
            .unwrap();
        put_node(&session, 3).unwrap();
    }

    #[test]
    fn writes_from_an_inspect_point_callback_are_refused() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        put_node(&session, 1).unwrap();
        let read = session.local_read();

        assert_refused(
            read.inspect_point(CfId::Nodes, LogicalValue::U64(1), |value| {
                assert_eq!(value, Some(&[1u8][..]));
                put_node(&session, 2)
            }),
        );
        assert_eq!(session.live.count(), 0);
        put_node(&session, 2).unwrap();
    }

    #[test]
    fn composite_count_families_traverse_one_type_stored_keys_and_gaps() {
        // Each family's key is a prefix followed by a type. The stored rows are one before the
        // prefix under test, two types of it and one after it.
        struct Family {
            family: CfId,
            rows: [(Owned, Owned); 4],
            every_type: (Vec<u8>, Vec<u8>),
            one_type: (Vec<u8>, Vec<u8>),
            gap: (Vec<u8>, Vec<u8>),
        }

        let pair = |a, b, ty, edge| tables::k_pair(a, b, ty, edge).to_vec();
        let degree = |node, dir, ty| tables::k_degree(node, dir, ty).to_vec();
        let node_type = |node, ty| tables::k_node_ty(node, ty).to_vec();
        let row = |key: Vec<u8>, value: Owned| (Owned::Bytes(key), value);
        let families = [
            Family {
                family: CfId::OutPair,
                rows: [
                    row(pair(1, 9, 10, 5), Owned::Unit),
                    row(pair(2, 3, 10, 100), Owned::Unit),
                    row(pair(2, 3, 20, 101), Owned::Unit),
                    row(pair(3, 1, 10, 102), Owned::Unit),
                ],
                every_type: (pair(2, 3, 0, 0), pair(2, 3, u32::MAX, u64::MAX)),
                one_type: (pair(2, 3, 10, 0), pair(2, 3, 10, u64::MAX)),
                gap: (pair(2, 4, 0, 0), pair(2, 4, u32::MAX, u64::MAX)),
            },
            Family {
                family: CfId::Degree,
                rows: [
                    row(degree(1, 1, 30), Owned::U64(7)),
                    row(degree(2, 0, 10), Owned::U64(1)),
                    row(degree(2, 0, 20), Owned::U64(2)),
                    row(degree(2, 1, 10), Owned::U64(3)),
                ],
                every_type: (degree(2, 0, 0), degree(2, 0, u32::MAX)),
                one_type: (degree(2, 0, 10), degree(2, 0, 10)),
                gap: (degree(2, 0, 11), degree(2, 0, 19)),
            },
            Family {
                family: CfId::SelfLoopDegree,
                rows: [
                    row(node_type(1, 30), Owned::U64(7)),
                    row(node_type(2, 10), Owned::U64(1)),
                    row(node_type(2, 20), Owned::U64(2)),
                    row(node_type(3, 10), Owned::U64(3)),
                ],
                every_type: (node_type(2, 0), node_type(2, u32::MAX)),
                one_type: (node_type(2, 10), node_type(2, 10)),
                gap: (node_type(2, 11), node_type(2, 19)),
            },
        ];

        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let puts: Vec<_> = families
            .iter()
            .flat_map(|case| {
                case.rows
                    .iter()
                    .rev()
                    .map(|(key, value)| (case.family, key.clone(), value.clone()))
            })
            .collect();
        commit_puts(&owner, &puts);
        let snapshot = owner.begin_read().unwrap();
        let session = owner.begin_write().unwrap();
        let read = session.local_read();

        for Family {
            family,
            rows,
            every_type,
            one_type,
            gap,
        } in &families
        {
            let expected = stored_rows(rows);
            let ends = |name, (low, high): &(Vec<u8>, Vec<u8>), inside| -> RangeCase {
                let key = |bytes: &Vec<u8>| Some(Owned::Bytes(bytes.clone()));
                (name, key(low), key(high), inside)
            };
            let stored = (expected[1].0.clone(), expected[2].0.clone());
            for (name, start, end, inside) in [
                ends("every type", every_type, 1..3),
                ends("one type", one_type, 1..2),
                ends("the stored keys", &stored, 1..3),
                ends("a gap", gap, 0..0),
            ] {
                let mut owned = snapshot
                    .traverse(*family, case_bounds(&start, &end))
                    .unwrap();
                assert_eq!(
                    collect_owned(&mut owned),
                    expected[inside.clone()],
                    "{family:?}, {name}, owned cursor"
                );
                let mut local = read
                    .borrowing_traversal(*family, case_bounds(&start, &end))
                    .unwrap();
                assert_eq!(
                    collect(&mut local),
                    expected[inside],
                    "{family:?}, {name}, local cursor"
                );
            }
        }
    }

    #[test]
    fn batch_index_families_traverse_pending_rows_within_bounds() {
        let bytes = |value: &[u8]| Owned::Bytes(value.to_vec());
        let catalog = |id| bytes(&tables::k_gen(id, 1));
        let families = [
            (
                CfId::IndexCatalog,
                [200, 201, 202, 205, 206].map(catalog),
                [203, 204].map(catalog),
                (catalog(203), catalog(204)),
            ),
            (
                CfId::IndexJobs,
                [200, 201, 202, 205, 206].map(Owned::U32),
                [203, 204].map(Owned::U32),
                (Owned::U32(203), Owned::U32(204)),
            ),
        ];

        for (family, kept, discarded, gap) in families {
            let dir = ScratchDir::new();
            let owner = fresh_owner(&dir);
            let rows: Vec<(Owned, Owned)> = kept
                .iter()
                .enumerate()
                .map(|(at, key)| (key.clone(), bytes(&[at as u8; 3])))
                .collect();
            // The third row and everything discarded differ between the store and the batch.
            let [deleted, short_lived] = discarded;
            let mut committed: Vec<_> = [&rows[0], &rows[1], &rows[3], &rows[4]]
                .into_iter()
                .map(|(key, value)| (family, key.clone(), value.clone()))
                .collect();
            committed.push((family, deleted.clone(), bytes(b"stored")));
            commit_puts(&owner, &committed);

            let session = owner.begin_write().unwrap();
            let mut batch = session.mutation_batch().unwrap();
            batch.blind_delete(family, deleted.logical()).unwrap();
            batch
                .blind_put(family, rows[2].0.logical(), rows[2].1.logical())
                .unwrap();
            batch
                .blind_put(family, short_lived.logical(), LogicalValue::Bytes(b"gone"))
                .unwrap();
            batch.blind_delete(family, short_lived.logical()).unwrap();

            let expected = stored_rows(&rows);
            for (name, start, end, inside) in ranges_over(&rows, gap) {
                let mut cursor = batch.traverse(family, case_bounds(&start, &end)).unwrap();
                assert_eq!(collect(&mut cursor), expected[inside], "{family:?}, {name}");
            }
        }
    }

    #[test]
    fn cursors_are_not_send() {
        assert_not_impl!(RocksBorrowingTraversal<'static>: Send);
        assert_not_impl!(RocksBorrowingTraversal<'static>: Sync);
        assert_not_impl!(super::super::read::RocksLocalRead<'static>: Send);
    }
}
