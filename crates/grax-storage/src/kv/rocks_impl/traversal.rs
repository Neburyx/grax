//! The transaction-local borrowing cursor shared by the mutation batch and the local read, and the
//! family sets each of them may traverse.

use std::{cell::Cell, marker::PhantomData, ops::Bound, rc::Rc};

use rocksdb::{AsColumnFamilyRef, DBAccess, DBRawIteratorWithThreadMode};

use crate::{
    kv::{
        codec::Codec,
        family::CfId,
        traversal::{BorrowingCursor, TraversalBound, TraversalBounds, TraversalEntry},
    },
    StorageError,
};

use super::{codec_error, definitions::NativeTxn, io};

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
pub(super) struct LiveReads(Cell<usize>);

impl LiveReads {
    pub(super) fn enter(&self) -> LiveRead<'_> {
        self.0.set(self.0.get() + 1);
        LiveRead(self)
    }

    /// The class matches what redb reports when a table is still open: an I/O error.
    pub(super) fn refuse_write(&self) -> Result<(), StorageError> {
        if self.0.get() == 0 {
            Ok(())
        } else {
            Err(StorageError::Io(
                "write refused: a cursor or read is still live on this write session".to_owned(),
            ))
        }
    }

    #[cfg(test)]
    pub(super) fn count(&self) -> usize {
        self.0.get()
    }
}

/// One live read; released when dropped.
pub(super) struct LiveRead<'a>(&'a LiveReads);

impl Drop for LiveRead<'_> {
    fn drop(&mut self) {
        self.0 .0.set(self.0 .0.get() - 1);
    }
}

enum Position {
    Start(Bound<Vec<u8>>),
    Running,
    Done,
}

/// Where one forward scan is and where it stops. It enforces both endpoints itself rather than
/// through engine read options, and is driven one entry at a time over any raw iterator.
pub(super) struct Scan {
    position: Position,
    end: Bound<Vec<u8>>,
    unit_values: bool,
}

impl Scan {
    pub(super) fn new(family: CfId, bounds: TraversalBounds<'_>) -> Result<Self, StorageError> {
        Ok(Self {
            position: Position::Start(encode_bound(family, bounds.start)?),
            end: encode_bound(family, bounds.end)?,
            unit_values: family.descriptor().value == Codec::Unit,
        })
    }

    pub(super) fn step<'i, D: DBAccess>(
        &mut self,
        iter: &'i mut DBRawIteratorWithThreadMode<'_, D>,
    ) -> Result<Option<TraversalEntry<'i>>, StorageError> {
        match std::mem::replace(&mut self.position, Position::Running) {
            Position::Done => {
                self.position = Position::Done;
                return Ok(None);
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
            iter.status().map_err(io)?;
            return Ok(None);
        }
        if !self.within_end(iter) {
            self.position = Position::Done;
            return Ok(None);
        }
        let unit_values = self.unit_values;
        Ok(iter
            .item()
            .map(|(key, value)| TraversalEntry::new(key, if unit_values { &[] } else { value })))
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
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self, StorageError> {
        let scan = Scan::new(family, bounds)?;
        Ok(Self {
            iter: txn.raw_iterator_cf(handle),
            scan,
            _live: live.enter(),
            _not_send: PhantomData,
        })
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
mod tests {
    use crate::kv::owner::DatabaseOwner;
    use crate::{
        kv::{
            batch::MutationBatch, codec::LogicalValue, point::PointRead,
            traversal::BorrowingTraversal, write::WriteSession,
        },
        tables,
    };

    use super::super::{
        fixtures::{
            assert_codec, assert_not_impl, commit_puts, fresh_owner, reopen, samples,
            write_all_samples, Owned, BATCH_EXTENDED, BATCH_TRAVERSAL, LOCAL_TRAVERSAL,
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
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        for id in 1..=300u64 {
            session
                .blind_put(
                    CfId::Nodes,
                    LogicalValue::U64(id),
                    LogicalValue::Bytes(&[0xAB; 100]),
                )
                .unwrap();
        }
        session.commit().unwrap();
        let nodes = owner.family_handle(CfId::Nodes).unwrap();
        owner.inner.flush_cf(&nodes).unwrap();
        drop(nodes);
        drop(owner);

        let mut damaged = 0;
        for entry in std::fs::read_dir(dir.store()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|extension| extension == "sst") {
                let mut contents = std::fs::read(&path).unwrap();
                contents[50] ^= 0xFF;
                std::fs::write(&path, contents).unwrap();
                damaged += 1;
            }
        }
        assert!(damaged > 0, "the flush wrote no table file");

        let owner = reopen(&dir);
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
            matches!(&error, StorageError::Io(text) if text.contains("Corruption")),
            "{error:?}"
        );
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
    fn cursors_are_not_send() {
        assert_not_impl!(RocksBorrowingTraversal<'static>: Send);
        assert_not_impl!(RocksBorrowingTraversal<'static>: Sync);
        assert_not_impl!(super::super::read::RocksLocalRead<'static>: Send);
    }
}
