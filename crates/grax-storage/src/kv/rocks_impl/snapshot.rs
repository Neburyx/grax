//! The owned snapshot: point reads, owned traversal and entry counts, read through one lease's
//! native snapshot. Stored-byte diagnostics read the live engine's size properties and are not
//! snapshot-scoped, and family validation checks the database handle, not the snapshot.

use std::sync::Arc;

use rocksdb::{
    properties::{CUR_SIZE_ALL_MEM_TABLES, TOTAL_SST_FILES_SIZE},
    DBRawIteratorWithThreadMode,
};

use crate::{
    kv::{
        codec::LogicalValue,
        family::CfId,
        latch::{Apart, ReaderLatch},
        point::PointRead,
        traversal::{
            OwnedTraversal, SnapshotDiagnostics, SnapshotTraversal, TraversalBound,
            TraversalBounds, TraversalEntry,
        },
    },
    StorageError,
};

use super::{
    bound_family, codec_error,
    definitions::NativeDb,
    lease::{LeasedIter, RocksSnapshotHandle},
    read::RocksValueGuard,
    shared::{Share, Shared, SKIPPED},
    status::{is_skip_limit, Site},
    traversal::Scan,
    RocksDatabaseOwner,
};

/// The families a snapshot can traverse.
fn snapshot_traversal_supported(family: CfId) -> bool {
    matches!(
        family,
        CfId::OutAdj
            | CfId::InAdj
            | CfId::LabelIndex
            | CfId::Nodes
            | CfId::Edges
            | CfId::PropIndex
            | CfId::OutPair
            | CfId::Degree
            | CfId::SelfLoopDegree
            | CfId::LabelRev
            | CfId::ReltypeRev
            | CfId::PropkeyRev
            | CfId::IndexByDefinition
            | CfId::Meta
            | CfId::StatReltypeCount
            | CfId::IndexCatalog
            | CfId::IndexJobs
            | CfId::StatIndexValueCount
    )
}

/// The families a snapshot can count.
fn entry_count_supported(family: CfId) -> bool {
    matches!(
        family,
        CfId::LabelRev
            | CfId::ReltypeRev
            | CfId::PropkeyRev
            | CfId::IndexByDefinition
            | CfId::Edges
            | CfId::Nodes
            | CfId::OutAdj
            | CfId::InAdj
            | CfId::OutPair
            | CfId::Degree
            | CfId::SelfLoopDegree
            | CfId::LabelIndex
            | CfId::StatLabelCount
            | CfId::StatReltypeCount
    )
}

/// The families whose stored bytes a snapshot reports.
fn stored_bytes_supported(family: CfId) -> bool {
    matches!(
        family,
        CfId::Nodes
            | CfId::Edges
            | CfId::OutAdj
            | CfId::InAdj
            | CfId::OutPair
            | CfId::LabelIndex
            | CfId::Degree
            | CfId::SelfLoopDegree
            | CfId::StatLabelCount
            | CfId::StatReltypeCount
            | CfId::PropIndex
            | CfId::StatIndexValueCount
    )
}

/// A snapshot lease plus an opaque retention token `R` that every cursor it yields carries a clone
/// of; a cursor drops its clone at its own terminal result or when it drops, so the token lives
/// until the live parent snapshot and every unfinished cursor have finished or dropped. Dropping
/// the parent gives up its share of the lease and then its token clone; the native snapshot is
/// released by whoever holds the last share, so cursors keep reading after the snapshot they came
/// from is gone. A cursor holds its share until its own terminal result or its drop.
pub(crate) struct RocksSnapshot<R> {
    handle: Option<RocksSnapshotHandle>,
    /// Held by an `Arc` of this reader's own, which is what its cursors keep a share of.
    retention: Option<Arc<Apart<R>>>,
}

impl RocksSnapshot<()> {
    /// Takes one native snapshot of `owner`'s database.
    pub(super) fn begin(owner: &RocksDatabaseOwner) -> Self {
        Self::new(
            RocksSnapshotHandle::register(&owner.inner, &owner.leases, &owner.latch),
            (),
        )
    }
}

impl<R> RocksSnapshot<R> {
    pub(crate) fn new(handle: RocksSnapshotHandle, retention: R) -> Self {
        Self {
            handle: Some(handle),
            retention: Some(Arc::new(Apart(retention))),
        }
    }

    pub(super) fn handle(&self) -> &RocksSnapshotHandle {
        self.handle
            .as_ref()
            .expect("snapshot handle accessed after release")
    }

    /// Consuming reclaim of the lease share, discarding the retention token. Narrowly scoped to
    /// the one momentary `R = ()` probe `Database::lease_snapshot` opens to read `commit_seq`
    /// before the real token exists: the lease is not released, only re-wrapped by [`Self::new`].
    pub(crate) fn into_txn(mut self) -> RocksSnapshotHandle {
        self.handle
            .take()
            .expect("snapshot handle accessed after release")
    }

    /// Confirms `family`'s column family is open on this snapshot's database, the counterpart of
    /// opening the family's table read-only.
    pub(crate) fn validate_family(&self, family: CfId) -> Result<(), StorageError> {
        bound_family(self.handle().db(), family).map(drop)
    }
}

#[cfg(test)]
impl<R> RocksSnapshot<R> {
    /// This reader and each of its cursors that has not given the token up.
    pub(super) fn token_holders(&self) -> usize {
        self.retention.as_ref().map_or(0, Arc::strong_count)
    }
}

impl<R: Clone> RocksSnapshot<R> {
    fn retention(&self) -> Arc<Apart<R>> {
        Arc::clone(
            self.retention
                .as_ref()
                .expect("snapshot retention accessed after release"),
        )
    }
}

impl<R: Clone> RocksSnapshot<R> {
    /// Another share of the same native snapshot and retention token, for another thread: its
    /// cursors are counted apart from this one's.
    pub(crate) fn fork(&self) -> Self {
        Self::new(self.handle().fork(), R::clone(&self.retention().0))
    }

    /// An iterator over `family` at this snapshot that stops at `end`, for seeking to and fro.
    pub(crate) fn key_probe(
        &self,
        family: CfId,
        end: TraversalBound<'_>,
    ) -> Result<KeyProbe, StorageError> {
        let bounds = TraversalBounds {
            start: TraversalBound::Unbounded,
            end,
        };
        let latch = self.handle().latch();
        let mut scan = Scan::new(family, bounds, Arc::clone(latch))?;
        Ok(KeyProbe {
            iter: LeasedIter::open(self.handle(), family, &mut scan)?,
            latch: Arc::clone(latch),
            #[cfg(test)]
            family,
        })
    }
}

/// Seeks over one family's keys. It borrows nothing, but is meant to be dropped at once: it holds
/// no retention token of its own, so the snapshot it came from must outlive it.
pub(crate) struct KeyProbe {
    iter: LeasedIter,
    latch: ReaderLatch,
    #[cfg(test)]
    family: CfId,
}

impl KeyProbe {
    /// The first key at or after `key`.
    pub(crate) fn seek(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.land(|iter| iter.seek(key))
    }

    /// The last key below the end.
    pub(crate) fn last(&mut self) -> Result<Option<Vec<u8>>, StorageError> {
        self.land(|iter| iter.seek_to_last())
    }

    fn land(
        &mut self,
        place: impl FnOnce(&mut DBRawIteratorWithThreadMode<'_, NativeDb>),
    ) -> Result<Option<Vec<u8>>, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(self.family)?;
        self.latch.forced_read()?;
        // A probe that finds nothing must not pass a store known to be damaged off as empty.
        if let Some(failure @ StorageError::Corrupt(_)) = self.latch.failure() {
            return Err(failure.clone());
        }
        let latch = &self.latch;
        self.iter.with_iter(|iter| {
            place(iter);
            match iter.key() {
                Some(key) => Ok(Some(key.to_vec())),
                None => iter
                    .status()
                    .map(|()| None)
                    .map_err(|error| latch.engine_status(&error, Site::Read)),
            }
        })
    }
}

impl<R> Drop for RocksSnapshot<R> {
    fn drop(&mut self) {
        drop(self.handle.take());
        drop(self.retention.take());
    }
}

impl<R> PointRead for RocksSnapshot<R> {
    type Guard = RocksValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let value = self.handle().get(family, key.as_bytes())?;
        Ok(value.map(RocksValueGuard))
    }

    fn check_readable(&self) -> Result<(), StorageError> {
        self.handle().latch().forced_read()
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        self.handle().inspect(family, key.as_bytes(), inspect)
    }
}

/// An owned forward cursor over one family at one snapshot. `Send` and `'static`, and used by one
/// thread at a time. It gives up its iterator, then its lease share, then its token clone, and does
/// so at exhaustion or its first error as well as on drop; later polls return `Ok(None)`.
pub(crate) struct RocksTraversal<R> {
    iter: Option<LeasedIter>,
    scan: Scan,
    retention: Option<Arc<Apart<R>>>,
    /// Set while the rows come from an expansion's shared iterator.
    sharing: Option<Box<Sharing>>,
}

/// One source's range, read through the shared iterator.
struct Sharing {
    share: Share,
    shared: Option<Shared>,
    lease: RocksSnapshotHandle,
    family: CfId,
    start: Vec<u8>,
    end: Vec<u8>,
    /// The last key yielded, empty before the first.
    last: Vec<u8>,
}

impl<R> RocksTraversal<R> {
    fn release(&mut self) {
        // One that ended or was left early is good for the next source; a failed one is gone.
        if let Some(mut sharing) = self.sharing.take() {
            if let Some(shared) = sharing.shared.take() {
                sharing.share.give_back(shared);
            }
        }
        drop(self.iter.take());
        drop(self.retention.take());
        self.scan.finish();
    }
}

impl<R> OwnedTraversal for RocksTraversal<R> {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError> {
        if self.sharing.is_some() {
            match self.next_shared() {
                Ok(Shown::Row) => {
                    let sharing = self.sharing.as_mut().expect("still sharing");
                    let shared = sharing.shared.as_mut().expect("kept for its row");
                    return Ok(Some(shared.iter.current(&self.scan)));
                }
                Ok(Shown::End) => {
                    self.release();
                    return Ok(None);
                }
                // The rest of the source is read through the bounded iterator now open.
                Ok(Shown::GaveUp) => {}
                Err(error) => {
                    if let Some(sharing) = self.sharing.as_mut() {
                        sharing.shared = None;
                    }
                    self.release();
                    return Err(error);
                }
            }
        }
        let Some(iter) = self.iter.as_mut() else {
            return Ok(None);
        };
        match iter.advance(&mut self.scan) {
            Ok(true) => {}
            Ok(false) => {
                self.release();
                return Ok(None);
            }
            Err(error) => {
                self.release();
                return Err(error);
            }
        }
        let iter = self.iter.as_mut().expect("the advance kept the iterator");
        Ok(Some(iter.current(&self.scan)))
    }
}

/// What a move of the shared iterator came to.
enum Shown {
    Row,
    End,
    GaveUp,
}

impl<R> RocksTraversal<R> {
    fn next_shared(&mut self) -> Result<Shown, StorageError> {
        let sharing = self.sharing.as_mut().expect("sharing");
        let latch = sharing.lease.latch();
        #[cfg(test)]
        crate::kv::read_fault::check(sharing.family)?;
        latch.forced_read()?;
        let shared = sharing.shared.as_mut().expect("present until release");
        if sharing.last.is_empty() {
            shared.position(&sharing.start);
        } else {
            shared.step();
        }
        let (last, end) = (&mut sharing.last, sharing.end.as_slice());
        let row = shared.iter.with_iter(|iter| match iter.key() {
            Some(key) if key <= end => {
                last.clear();
                last.extend_from_slice(key);
                Ok(true)
            }
            Some(_) => Ok(false),
            None => iter.status().map(|()| false),
        });
        match row {
            Ok(true) => {
                shared.read(&sharing.last);
                Ok(Shown::Row)
            }
            Ok(false) => Ok(Shown::End),
            Err(error) if is_skip_limit(&error.kind(), error.as_ref()) => {
                sharing.share.gave_up();
                sharing.shared = None;
                let start = if sharing.last.is_empty() {
                    TraversalBound::Included(LogicalValue::Bytes(&sharing.start))
                } else {
                    TraversalBound::Excluded(LogicalValue::Bytes(&sharing.last))
                };
                let end = TraversalBound::Included(LogicalValue::Bytes(&sharing.end));
                let bounds = TraversalBounds { start, end };
                let mut scan = Scan::new(sharing.family, bounds, Arc::clone(latch))?;
                self.iter = Some(LeasedIter::open(&sharing.lease, sharing.family, &mut scan)?);
                self.scan = scan;
                self.sharing = None;
                Ok(Shown::GaveUp)
            }
            Err(error) => Err(latch.engine_status(&error, Site::Read)),
        }
    }
}

impl<R> Drop for RocksTraversal<R> {
    fn drop(&mut self) {
        self.release();
    }
}

impl<R: Clone + Send + Sync + 'static> RocksSnapshot<R> {
    /// As `traverse` from `start` to `end`, both included, for one source of the expansion that
    /// holds `share`. The sources after the first are read through one iterator.
    pub(crate) fn traverse_shared(
        &self,
        share: &Share,
        family: CfId,
        start: &[u8],
        end: &[u8],
    ) -> Result<RocksTraversal<R>, StorageError> {
        let bounds = TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(start)),
            end: TraversalBound::Included(LogicalValue::Bytes(end)),
        };
        if !share.next_source() {
            return self.traverse(family, bounds);
        }
        let handle = self.handle();
        let unbounded = TraversalBounds::UNBOUNDED;
        let mut scan = Scan::new(family, unbounded, Arc::clone(handle.latch()))?;
        scan.skip_limit = SKIPPED;
        let shared = match share.take(family, handle) {
            Some(shared) => shared,
            None => {
                let iter = LeasedIter::open(handle, family, &mut scan)?;
                Shared::new(iter, family, self.retention())
            }
        };
        Ok(RocksTraversal {
            iter: None,
            scan,
            retention: Some(self.retention()),
            sharing: Some(Box::new(Sharing {
                share: share.clone(),
                shared: Some(shared),
                lease: handle.share(),
                family,
                start: start.to_vec(),
                end: end.to_vec(),
                last: Vec::new(),
            })),
        })
    }
}

impl<R: Clone + Send + Sync + 'static> SnapshotTraversal for RocksSnapshot<R> {
    type Cursor = RocksTraversal<R>;

    fn traverse(
        &self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor, StorageError> {
        if !snapshot_traversal_supported(family) {
            return Err(StorageError::Codec(format!(
                "snapshot traversal is unsupported for family {}",
                family.descriptor().name
            )));
        }
        let mut scan = Scan::new(family, bounds, Arc::clone(self.handle().latch()))?;
        let iter = LeasedIter::open(self.handle(), family, &mut scan)?;
        Ok(RocksTraversal {
            iter: Some(iter),
            scan,
            retention: Some(self.retention()),
            sharing: None,
        })
    }

    /// Counts by iterating the family at this snapshot, so the figure is exact.
    fn entry_count(&self, family: CfId) -> Result<u64, StorageError> {
        if !entry_count_supported(family) {
            return Err(StorageError::Codec(format!(
                "snapshot entry count is unsupported for family {}",
                family.descriptor().name
            )));
        }
        self.handle().count(family)
    }
}

impl<R> SnapshotDiagnostics for RocksSnapshot<R> {
    /// The engine's own figure for the family: bytes in its table files plus bytes in its
    /// memtables. It is read from the live engine through this snapshot's database handle, not at
    /// the snapshot.
    fn family_stored_bytes(&self, family: CfId) -> Result<u64, StorageError> {
        if !stored_bytes_supported(family) {
            return Err(StorageError::Codec(format!(
                "snapshot stored-bytes diagnostic is unsupported for family {}",
                family.descriptor().name
            )));
        }
        let db = self.handle().db();
        let family_handle = bound_family(db, family)?;
        let property = |name: &rocksdb::properties::PropName| {
            db.property_int_value_cf(&family_handle, name.as_c_str())
                .map_err(|error| self.handle().latch().engine_status(&error, Site::Measure))?
                .ok_or_else(|| {
                    StorageError::Io(format!(
                        "the engine reported no {} for column family {}",
                        name.as_str(),
                        family.descriptor().name
                    ))
                })
        };
        property(TOTAL_SST_FILES_SIZE)?
            .checked_add(property(CUR_SIZE_ALL_MEM_TABLES)?)
            .ok_or_else(|| {
                StorageError::Io("column family stored-byte total overflowed".to_owned())
            })
    }
}

#[cfg(test)]
mod tests {
    use grax_core::{NodeId, PropMap, RelTypeId};

    use crate::kv::lifecycle::DatabaseLifecycle;
    use crate::kv::owner::DatabaseOwner;
    use crate::kv::{
        batch::MutationBatch,
        point::ValueGuard,
        traversal::{TraversalBound, TraversalBounds},
        write::WriteSession,
    };
    use crate::{tables, Database, PathLock};

    use super::super::{
        definitions::default_family_is_empty,
        fixtures::{
            assert_codec, case_bounds, collect_owned, commit_puts, damaged_nodes_store, expect_err,
            fresh_owner, native_snapshots, owner_without, ranges_over, raw_rows, reopen, samples,
            stored_rows, write_all_samples, Owned, ENTRY_COUNT, NODE_ID, SESSION_BLIND_PUT,
            SNAPSHOT_TRAVERSAL, STORED_BYTES,
        },
        lifecycle::RocksDatabaseLifecycle,
        scratch::ScratchDir,
    };
    use super::*;

    #[test]
    fn a_cursor_keeps_the_path_lock_after_every_database_handle_and_the_view_drop() {
        let dir = ScratchDir::new();
        let database = Database::create(dir.store()).unwrap();
        let source = database.create_node(vec![], PropMap::new()).unwrap();
        let target = database.create_node(vec![], PropMap::new()).unwrap();
        let edge = database
            .create_edge(source, target, RelTypeId(1), PropMap::new())
            .unwrap();
        let clone = database.clone();
        let mut cursor = {
            let view = database.snapshot_read().unwrap();
            view.lease().traverse(CfId::OutAdj, unbounded()).unwrap()
        };
        drop(clone);
        drop(database);

        // The engine handle the cursor also holds would refuse a second open by itself, so the
        // process's path lock is asked directly.
        let resolved = RocksDatabaseLifecycle::resolve_target(&dir.store()).unwrap();
        assert!(matches!(
            PathLock::acquire(&resolved),
            Err(StorageError::DatabaseBusy { .. })
        ));

        let rows = collect_owned(&mut cursor);
        drop(PathLock::acquire(&resolved).unwrap());
        assert_eq!(rows.len(), 1);
        let key: &[u8; 20] = rows[0].0.as_slice().try_into().unwrap();
        assert_eq!(tables::split_out(key), (1, edge.get()));
        assert_eq!(rows[0].1, target.get().to_be_bytes());

        drop(cursor);
        drop(PathLock::acquire(&resolved).unwrap());
    }

    #[test]
    fn a_cursor_of_a_fork_adds_to_no_count_the_first_reader_counts_on() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let first = owner.begin_read().unwrap();
        let fork = first.fork();
        let own = first.handle().latch();
        assert!(!Arc::ptr_eq(own, fork.handle().latch()));
        assert!(Arc::ptr_eq(&own.0, &fork.handle().latch().0));
        let counts = || (Arc::strong_count(own), Arc::strong_count(&own.0));
        let before = counts();
        let cursor = fork.traverse(CfId::OutAdj, unbounded()).unwrap();
        assert_eq!(counts(), before);
        drop(cursor);
    }

    #[test]
    fn snapshot_hydration_of_a_missing_node_is_none() {
        let dir = ScratchDir::new();
        let node = {
            let database = Database::create(dir.store()).unwrap();
            database.create_node(vec![], PropMap::new()).unwrap()
        };
        let database = Database::open(dir.store()).unwrap();
        let view = database.snapshot_read().unwrap();
        let id = database.database_id();
        assert_eq!(view.node(node, id).unwrap().unwrap().id, node);
        assert!(view.node(NodeId(999), id).unwrap().is_none());
    }

    fn name(family: CfId) -> &'static str {
        family.descriptor().name
    }

    fn unbounded() -> TraversalBounds<'static> {
        TraversalBounds::UNBOUNDED
    }

    fn sample_value(family: CfId) -> Owned {
        samples()
            .into_iter()
            .find(|sample| sample.family == family)
            .unwrap()
            .value
    }

    #[test]
    fn snapshot_point_reads_cover_all_25_families_after_reopen() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        drop(owner);

        let owner = reopen(&dir);
        let snapshot = owner.begin_read().unwrap();
        let all = samples();
        assert_eq!(all.len(), 25);
        for sample in &all {
            let hit = snapshot
                .point_get(sample.family, sample.key.logical())
                .unwrap()
                .unwrap_or_else(|| panic!("{:?} has no row", sample.family));
            assert_eq!(hit.as_bytes(), sample.raw_value, "{:?}", sample.family);
            assert!(
                raw_rows(&owner.inner, sample.family)
                    .contains(&(sample.raw_key.clone(), sample.raw_value.clone())),
                "{:?}",
                sample.family
            );
            let miss = sample.key.missing();
            assert!(
                snapshot
                    .point_get(sample.family, miss.logical())
                    .unwrap()
                    .is_none(),
                "{:?}",
                sample.family
            );
        }
        assert!(default_family_is_empty(&owner.inner).unwrap());
        let error = expect_err(snapshot.point_get(CfId::Nodes, LogicalValue::Utf8("not an id")));
        assert!(matches!(error, StorageError::Codec(text) if text.starts_with("WrongKind")));
    }

    #[test]
    fn snapshot_inspection_reads_at_the_snapshot_and_passes_errors_through() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let put = |value: &[u8]| {
            let row = (
                CfId::Nodes,
                Owned::U64(NODE_ID),
                Owned::Bytes(value.to_vec()),
            );
            commit_puts(&owner, &[row]);
        };
        put(b"before");
        let snapshot = owner.begin_read().unwrap();
        put(b"after");

        let read = |id: u64| {
            snapshot.inspect_point(CfId::Nodes, LogicalValue::U64(id), |value| {
                Ok(value.map(<[u8]>::to_vec))
            })
        };
        assert_eq!(read(NODE_ID).unwrap().as_deref(), Some(&b"before"[..]));
        assert_eq!(read(NODE_ID + 1).unwrap(), None);

        let refuse = |_: Option<&[u8]>| -> Result<(), StorageError> {
            Err(StorageError::Io("from the closure".to_owned()))
        };
        let error = expect_err(snapshot.inspect_point(
            CfId::Nodes,
            LogicalValue::Utf8("not an id"),
            refuse,
        ));
        assert!(matches!(error, StorageError::Codec(text) if text.starts_with("WrongKind")));
        let error =
            expect_err(snapshot.inspect_point(CfId::Nodes, LogicalValue::U64(NODE_ID), refuse));
        assert!(matches!(error, StorageError::Io(text) if text == "from the closure"));
    }

    #[test]
    fn snapshot_traversal_supports_exactly_eighteen_families_with_their_stored_shape() {
        assert_eq!(SNAPSHOT_TRAVERSAL.len(), 18);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let snapshot = owner.begin_read().unwrap();

        for sample in samples() {
            let family = sample.family;
            let result = snapshot.traverse(family, unbounded());
            if SNAPSHOT_TRAVERSAL.contains(&family) {
                let rows = collect_owned(&mut result.unwrap());
                let expected = (sample.raw_key.clone(), sample.raw_value.clone());
                if family == CfId::Meta {
                    assert_eq!(rows.len(), 2, "the sample and commit_seq");
                    assert!(rows.contains(&expected));
                } else {
                    assert_eq!(rows, vec![expected], "{family:?}");
                }
            } else {
                assert_codec(
                    result,
                    &format!(
                        "snapshot traversal is unsupported for family {}",
                        name(family)
                    ),
                );
                let wrong_kind = TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Utf8("wrong")),
                    end: TraversalBound::Unbounded,
                };
                assert_codec(
                    snapshot.traverse(family, wrong_kind),
                    &format!(
                        "snapshot traversal is unsupported for family {}",
                        name(family)
                    ),
                );
            }
        }
    }

    #[test]
    fn snapshot_traversal_endpoint_matrix_matches_the_expected_ranges() {
        const IDS: [u64; 3] = [10, 20, 30];
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let rows: Vec<_> = IDS
            .iter()
            .rev()
            .map(|id| {
                (
                    CfId::Nodes,
                    Owned::U64(*id),
                    Owned::Bytes(id.to_be_bytes().to_vec()),
                )
            })
            .collect();
        commit_puts(&owner, &rows);
        let snapshot = owner.begin_read().unwrap();

        let edges: [Option<(u64, bool)>; 8] = [
            None,
            Some((20, true)),
            Some((20, false)),
            Some((15, true)),
            Some((15, false)),
            Some((30, true)),
            Some((30, false)),
            Some((40, true)),
        ];
        let bound = |edge: Option<(u64, bool)>| match edge {
            None => TraversalBound::Unbounded,
            Some((id, true)) => TraversalBound::Included(LogicalValue::U64(id)),
            Some((id, false)) => TraversalBound::Excluded(LogicalValue::U64(id)),
        };
        let past_start = |edge: Option<(u64, bool)>, id: u64| match edge {
            None => true,
            Some((from, true)) => id >= from,
            Some((from, false)) => id > from,
        };
        let before_end = |edge: Option<(u64, bool)>, id: u64| match edge {
            None => true,
            Some((to, true)) => id <= to,
            Some((to, false)) => id < to,
        };
        for start in edges {
            for end in edges {
                let bounds = TraversalBounds {
                    start: bound(start),
                    end: bound(end),
                };
                let mut cursor = snapshot.traverse(CfId::Nodes, bounds).unwrap();
                let expected: Vec<Vec<u8>> = IDS
                    .into_iter()
                    .filter(|id| past_start(start, *id) && before_end(end, *id))
                    .map(|id| id.to_be_bytes().to_vec())
                    .collect();
                let keys: Vec<_> = collect_owned(&mut cursor)
                    .into_iter()
                    .map(|(key, _)| key)
                    .collect();
                assert_eq!(keys, expected, "{start:?} to {end:?}");
                assert!(cursor.next_entry().unwrap().is_none(), "stays exhausted");
            }
        }
    }

    #[test]
    fn integer_key_families_traverse_big_endian_in_numeric_order_through_the_snapshot() {
        let wide: [u64; 9] = [
            1,
            0xFF,
            0x100,
            0xFFFF,
            0x1_0000,
            0x100_0000,
            0x1_0000_0000,
            0x0100_0000_0000_0000,
            u64::MAX,
        ];
        let narrow: [u32; 7] = [1, 0xFF, 0x100, 0xFFFF, 0x1_0000, 0x100_0000, u32::MAX];
        let wide_families = [CfId::Nodes, CfId::Edges];
        let narrow_families = [
            CfId::LabelRev,
            CfId::ReltypeRev,
            CfId::PropkeyRev,
            CfId::StatReltypeCount,
            CfId::IndexJobs,
        ];

        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let put = |family: CfId, key: Owned| {
            let value = sample_value(family);
            if SESSION_BLIND_PUT.contains(&family) {
                session
                    .blind_put(family, key.logical(), value.logical())
                    .unwrap();
            } else {
                session
                    .mutation_batch()
                    .unwrap()
                    .blind_put(family, key.logical(), value.logical())
                    .unwrap();
            }
        };
        for id in wide.iter().rev() {
            for family in wide_families {
                put(family, Owned::U64(*id));
            }
        }
        for id in narrow.iter().rev() {
            for family in narrow_families {
                put(family, Owned::U32(*id));
            }
        }
        session.commit().unwrap();

        let snapshot = owner.begin_read().unwrap();
        for family in wide_families {
            let keys: Vec<_> = collect_owned(&mut snapshot.traverse(family, unbounded()).unwrap())
                .into_iter()
                .map(|(key, _)| key)
                .collect();
            let expected: Vec<_> = wide.iter().map(|id| id.to_be_bytes().to_vec()).collect();
            assert_eq!(keys, expected, "{family:?}");
        }
        for family in narrow_families {
            let rows = collect_owned(&mut snapshot.traverse(family, unbounded()).unwrap());
            let expected: Vec<_> = narrow.iter().map(|id| id.to_be_bytes().to_vec()).collect();
            assert_eq!(
                rows.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
                expected,
                "{family:?}"
            );
            let value = sample_value(family);
            assert!(rows
                .iter()
                .all(|(_, stored)| stored.as_slice() == owned_bytes(&value)));
        }
    }

    fn owned_bytes(value: &Owned) -> Vec<u8> {
        match value {
            Owned::U32(value) => value.to_be_bytes().to_vec(),
            Owned::U64(value) => value.to_be_bytes().to_vec(),
            Owned::Utf8(value) => value.as_bytes().to_vec(),
            Owned::Unit => Vec::new(),
            Owned::Bytes(value) => value.clone(),
        }
    }

    #[test]
    fn entry_count_supports_exactly_fourteen_families() {
        assert_eq!(ENTRY_COUNT.len(), 14);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let empty = owner.begin_read().unwrap();
        for family in CfId::ALL {
            let result = empty.entry_count(family);
            if ENTRY_COUNT.contains(&family) {
                assert_eq!(result.unwrap(), 0, "{family:?}");
            } else {
                assert_codec(
                    result,
                    &format!(
                        "snapshot entry count is unsupported for family {}",
                        name(family)
                    ),
                );
            }
        }
        drop(empty);

        write_all_samples(&owner);
        commit_puts(
            &owner,
            &[
                (CfId::Nodes, Owned::U64(1), sample_value(CfId::Nodes)),
                (CfId::Nodes, Owned::U64(2), sample_value(CfId::Nodes)),
                (CfId::Edges, Owned::U64(3), sample_value(CfId::Edges)),
            ],
        );
        let snapshot = owner.begin_read().unwrap();
        for family in ENTRY_COUNT {
            let expected = match family {
                CfId::Nodes => 3,
                CfId::Edges => 2,
                _ => 1,
            };
            assert_eq!(
                snapshot.entry_count(family).unwrap(),
                expected,
                "{family:?}"
            );
        }
    }

    #[test]
    fn family_stored_bytes_supports_exactly_twelve_families() {
        assert_eq!(STORED_BYTES.len(), 12);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let snapshot = owner.begin_read().unwrap();
        let before = snapshot.family_stored_bytes(CfId::Nodes).unwrap();
        for family in CfId::ALL {
            let result = snapshot.family_stored_bytes(family);
            if STORED_BYTES.contains(&family) {
                assert!(result.unwrap() > 0, "{family:?}");
            } else {
                assert_codec(
                    result,
                    &format!(
                        "snapshot stored-bytes diagnostic is unsupported for family {}",
                        name(family)
                    ),
                );
            }
        }

        // Bytes that table-file compression cannot shrink.
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut incompressible = || {
            (0..256)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_be_bytes()[0]
                })
                .collect::<Vec<u8>>()
        };
        let rows: Vec<_> = (0..2_000u64)
            .map(|id| {
                (
                    CfId::Nodes,
                    Owned::U64(1_000 + id),
                    Owned::Bytes(incompressible()),
                )
            })
            .collect();
        commit_puts(&owner, &rows);
        let nodes = owner.family_handle(CfId::Nodes).unwrap();
        let grown = owner.begin_read().unwrap().family_stored_bytes(CfId::Nodes);
        assert!(grown.unwrap() > before + 2_000 * 256);
        owner.inner.flush_cf(&nodes).unwrap();
        let flushed = owner.begin_read().unwrap().family_stored_bytes(CfId::Nodes);
        assert!(flushed.unwrap() > 2_000 * 256);
    }

    #[test]
    fn validate_family_accepts_all_25_families_and_names_a_family_the_store_lacks() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let snapshot = owner.begin_read().unwrap();
        for family in CfId::ALL {
            snapshot.validate_family(family).unwrap();
        }
        drop(snapshot);
        drop(owner);

        let dir = ScratchDir::new();
        let owner = owner_without(&dir, CfId::IndexJobs);
        let snapshot = owner.begin_read().unwrap();
        for family in CfId::ALL {
            let result = snapshot.validate_family(family);
            if family == CfId::IndexJobs {
                let error = result.unwrap_err();
                assert!(matches!(error, StorageError::Io(text)
                    if text == "column family index_jobs is not open"));
            } else {
                result.unwrap();
            }
        }
    }

    #[test]
    fn damaged_blocks_fail_snapshot_reads_and_release_everything() {
        let dir = ScratchDir::new();
        let owner = damaged_nodes_store(&dir);
        let snapshot = owner.begin_read().unwrap();
        assert_eq!(owner.leases.live(), 1);

        let mut cursor = snapshot
            .traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert!(matches!(cursor.next_entry(), Err(StorageError::Corrupt(_))));
        let point = snapshot.point_get(CfId::Nodes, LogicalValue::U64(1));
        assert!(matches!(point, Err(StorageError::Corrupt(_))));
        assert!(matches!(
            snapshot.entry_count(CfId::Nodes),
            Err(StorageError::Corrupt(_))
        ));
        assert_eq!(owner.leases.live(), 1, "the failures opened nothing");
        assert_eq!(native_snapshots(&owner), Some(1));

        drop(cursor);
        assert_eq!(owner.leases.live(), 1, "the parent still holds the lease");
        drop(snapshot);
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
    }

    #[test]
    fn a_store_missing_nodes_fails_every_snapshot_read_typed() {
        let dir = ScratchDir::new();
        let owner = owner_without(&dir, CfId::Nodes);
        let snapshot = owner.begin_read().unwrap();
        let key = || LogicalValue::U64(NODE_ID);

        assert!(matches!(
            snapshot.point_get(CfId::Nodes, key()),
            Err(StorageError::Io(_))
        ));
        let inspected = snapshot.inspect_point(CfId::Nodes, key(), |_| Ok(()));
        assert!(matches!(inspected, Err(StorageError::Io(_))));
        let traversal = snapshot.traverse(CfId::Nodes, TraversalBounds::UNBOUNDED);
        assert!(matches!(traversal, Err(StorageError::Io(_))));
        assert!(matches!(
            snapshot.entry_count(CfId::Nodes),
            Err(StorageError::Io(_))
        ));
        assert!(matches!(
            snapshot.family_stored_bytes(CfId::Nodes),
            Err(StorageError::Io(_))
        ));
        assert!(matches!(
            snapshot.validate_family(CfId::Nodes),
            Err(StorageError::Io(_))
        ));

        assert_eq!(owner.leases.live(), 1);
        assert_eq!(native_snapshots(&owner), Some(1));
        drop(snapshot);
        assert_eq!(owner.leases.live(), 0);
        assert_eq!(native_snapshots(&owner), Some(0));
    }

    #[test]
    fn reads_go_through_the_lease_snapshot_not_the_live_database() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let before = owner.begin_read().unwrap();

        let added = Owned::U64(NODE_ID + 1);
        commit_puts(
            &owner,
            &[(CfId::Nodes, added.clone(), sample_value(CfId::Nodes))],
        );
        let after = owner.begin_read().unwrap();

        assert!(before
            .point_get(CfId::Nodes, added.logical())
            .unwrap()
            .is_none());
        assert!(after
            .point_get(CfId::Nodes, added.logical())
            .unwrap()
            .is_some());
        assert_eq!(before.entry_count(CfId::Nodes).unwrap(), 1);
        assert_eq!(after.entry_count(CfId::Nodes).unwrap(), 2);
        assert_eq!(
            collect_owned(&mut before.traverse(CfId::Nodes, unbounded()).unwrap()).len(),
            1
        );
        assert_eq!(
            collect_owned(&mut after.traverse(CfId::Nodes, unbounded()).unwrap()).len(),
            2
        );
        assert_eq!(native_snapshots(&owner), Some(2));
    }

    #[test]
    fn snapshot_cursors_and_write_sessions_do_not_touch_each_others_guards() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let snapshot = owner.begin_read().unwrap();
        let mut cursor = snapshot.traverse(CfId::Nodes, unbounded()).unwrap();

        let session = owner.begin_write().unwrap();
        let pending = Owned::U64(NODE_ID + 1);
        session
            .blind_put(
                CfId::Nodes,
                pending.logical(),
                sample_value(CfId::Nodes).logical(),
            )
            .unwrap();
        assert_eq!(session.live.count(), 0, "a snapshot cursor is no live read");
        {
            let local = session.local_read();
            let _live = local.borrowing_traversal(CfId::Nodes, unbounded()).unwrap();
            assert_eq!(session.live.count(), 1);
            let refused = session.blind_put(
                CfId::Nodes,
                pending.logical(),
                sample_value(CfId::Nodes).logical(),
            );
            assert!(matches!(refused, Err(StorageError::Io(_))));
            assert_eq!(
                collect_owned(&mut cursor).len(),
                1,
                "the pending row is not seen"
            );
        }
        assert_eq!(session.live.count(), 0);
        session.commit().unwrap();
        assert_eq!(
            owner
                .begin_read()
                .unwrap()
                .entry_count(CfId::Nodes)
                .unwrap(),
            2
        );
    }

    /// Commits `rows` in reverse key order, so the order read back is the engine's. The name and
    /// definition families are written by the session only.
    fn seed(owner: &RocksDatabaseOwner, family: CfId, rows: &[(Owned, Owned)]) {
        let session = owner.begin_write().unwrap();
        for (key, value) in rows.iter().rev() {
            if SESSION_BLIND_PUT.contains(&family) {
                session
                    .blind_put(family, key.logical(), value.logical())
                    .unwrap();
            } else {
                session
                    .mutation_batch()
                    .unwrap()
                    .blind_put(family, key.logical(), value.logical())
                    .unwrap();
            }
        }
        session.commit().unwrap();
    }

    fn check_ranges(
        snapshot: &RocksSnapshot<()>,
        family: CfId,
        rows: &[(Owned, Owned)],
        gap: (Owned, Owned),
    ) {
        let expected = stored_rows(rows);
        for (name, start, end, inside) in ranges_over(rows, gap) {
            let mut cursor = snapshot
                .traverse(family, case_bounds(&start, &end))
                .unwrap();
            assert_eq!(
                collect_owned(&mut cursor),
                expected[inside],
                "{family:?}, {name}"
            );
        }
    }

    #[test]
    fn name_and_definition_families_traverse_bounded_ranges_and_count_their_rows() {
        let names = |ids: &[u32]| -> Vec<(Owned, Owned)> {
            const NAMES: [&str; 6] = ["f", "a", "e", "b", "d", "c"];
            ids.iter()
                .zip(NAMES)
                .map(|(id, name)| (Owned::U32(*id), Owned::Utf8(name)))
                .collect()
        };
        let definition = |label, prop| Owned::Bytes(tables::k_gen(label, prop).to_vec());
        let definitions: Vec<(Owned, Owned)> =
            [(1, 9), (2, 3), (2, 7), (4, 1), (5, 2), (6, 6), (7, 7)]
                .into_iter()
                .map(|(label, prop)| (definition(label, prop), definition(prop, label)))
                .collect();
        let gap = || (Owned::U32(21), Owned::U32(29));
        // A different number of rows in each, so a count taken from the wrong family shows.
        let families = [
            (CfId::LabelRev, names(&[10, 20, 30, 40]), gap()),
            (CfId::ReltypeRev, names(&[10, 20, 30, 40, 50]), gap()),
            (CfId::PropkeyRev, names(&[10, 20, 30, 40, 50, 60]), gap()),
            (
                CfId::IndexByDefinition,
                definitions,
                (definition(2, 4), definition(2, 6)),
            ),
        ];

        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        for (family, rows, _) in &families {
            seed(&owner, *family, rows);
        }
        let snapshot = owner.begin_read().unwrap();
        for (family, rows, gap) in families {
            assert_eq!(
                snapshot.entry_count(family).unwrap(),
                rows.len() as u64,
                "{family:?}"
            );
            check_ranges(&snapshot, family, &rows, gap);
        }
    }

    #[test]
    fn index_families_traverse_bounded_ranges_through_the_snapshot() {
        let catalog = |id| Owned::Bytes(tables::k_gen(id, 1).to_vec());
        let row = |id: u32| Owned::Bytes(id.to_be_bytes().repeat(2));
        let ids = [1, 2, 0x100, 0x1_0000];
        let families = [
            (
                CfId::IndexCatalog,
                ids.map(|id| (catalog(id), row(id))),
                (catalog(3), catalog(0xFF)),
            ),
            (
                CfId::IndexJobs,
                ids.map(|id| (Owned::U32(id), row(id))),
                (Owned::U32(3), Owned::U32(0xFF)),
            ),
        ];

        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let empty = owner.begin_read().unwrap();
        for (family, _, _) in &families {
            let mut cursor = empty.traverse(*family, unbounded()).unwrap();
            assert!(collect_owned(&mut cursor).is_empty(), "{family:?}");
        }
        drop(empty);
        for (family, rows, _) in &families {
            seed(&owner, *family, rows);
        }
        let snapshot = owner.begin_read().unwrap();
        for (family, rows, gap) in families {
            check_ranges(&snapshot, family, &rows, gap);
        }
        assert_codec(
            snapshot.entry_count(CfId::IndexCatalog),
            "snapshot entry count is unsupported for family index_catalog",
        );
    }

    #[test]
    fn meta_text_and_reltype_count_ranges_traverse_through_the_snapshot() {
        // Every commit also stores `commit_seq` in `meta`, which sorts before these names.
        let meta = [("m_alpha", 1), ("m_beta", 2), ("m_delta", 3), ("m_zeta", 4)]
            .map(|(key, value)| (Owned::Utf8(key), Owned::Bytes(vec![value])));
        let counts = [10, 20, 30, 0x100].map(|id| (Owned::U32(id), Owned::U64(u64::from(id) + 1)));

        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        seed(&owner, CfId::Meta, &meta);
        seed(&owner, CfId::StatReltypeCount, &counts);
        let snapshot = owner.begin_read().unwrap();

        let expected = stored_rows(&meta);
        for (name, start, end, inside) in
            ranges_over(&meta, (Owned::Utf8("m_bz"), Owned::Utf8("m_c")))
        {
            // An unbounded read also yields the sequence row.
            if start.is_none() {
                continue;
            }
            let mut cursor = snapshot
                .traverse(CfId::Meta, case_bounds(&start, &end))
                .unwrap();
            assert_eq!(collect_owned(&mut cursor), expected[inside], "Meta, {name}");
        }
        let all = collect_owned(&mut snapshot.traverse(CfId::Meta, unbounded()).unwrap());
        assert_eq!(all.len(), 5, "Meta, unbounded");
        assert_eq!(all[0].0, tables::M_COMMIT_SEQ.as_bytes(), "Meta, unbounded");
        assert_eq!(all[1..], expected, "Meta, unbounded");

        check_ranges(
            &snapshot,
            CfId::StatReltypeCount,
            &counts,
            (Owned::U32(11), Owned::U32(19)),
        );
    }

    #[test]
    fn composite_adjacency_bounds_keep_their_disposition_and_reject_malformed_ends() {
        let out = |node, ty, edge| tables::k_out(node, ty, edge);
        let stored = [
            out(1, 7, 1),
            out(2, 1, 10),
            out(2, 1, 11),
            out(2, 2, 12),
            out(2, 3, 13),
            out(3, 1, 14),
        ];
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let rows: Vec<_> = stored
            .iter()
            .map(|key| (Owned::Bytes(key.to_vec()), Owned::U64(9)))
            .collect();
        seed(&owner, CfId::OutAdj, &rows);
        let snapshot = owner.begin_read().unwrap();

        // Two stored keys, and the two ends of the empty stretch between types 1 and 2.
        let (low, high) = (out(2, 1, 11), out(2, 2, 12));
        let (gap_low, gap_high) = (out(2, 1, u64::MAX), out(2, 2, 0));
        /// A stored key and whether the end includes it.
        type Edge = Option<([u8; 20], bool)>;
        let edges: [(&str, Edge); 7] = [
            ("open", None),
            ("from low", Some((low, true))),
            ("past low", Some((low, false))),
            ("from high", Some((high, true))),
            ("past high", Some((high, false))),
            ("gap low", Some((gap_low, true))),
            ("gap high", Some((gap_high, true))),
        ];
        fn bound(edge: &Edge) -> TraversalBound<'_> {
            match edge {
                None => TraversalBound::Unbounded,
                Some((key, true)) => TraversalBound::Included(LogicalValue::Bytes(key)),
                Some((key, false)) => TraversalBound::Excluded(LogicalValue::Bytes(key)),
            }
        }
        for (from, start) in &edges {
            for (to, end) in &edges {
                let bounds = TraversalBounds {
                    start: bound(start),
                    end: bound(end),
                };
                let expected: Vec<Vec<u8>> = stored
                    .iter()
                    .filter(|key| match start {
                        None => true,
                        Some((edge, true)) => *key >= edge,
                        Some((edge, false)) => *key > edge,
                    })
                    .filter(|key| match end {
                        None => true,
                        Some((edge, true)) => *key <= edge,
                        Some((edge, false)) => *key < edge,
                    })
                    .map(|key| key.to_vec())
                    .collect();
                let mut cursor = snapshot.traverse(CfId::OutAdj, bounds).unwrap();
                let keys: Vec<_> = collect_owned(&mut cursor)
                    .into_iter()
                    .map(|(key, _)| key)
                    .collect();
                assert_eq!(keys, expected, "start {from}, end {to}");
            }
        }

        let short = [0u8; 19];
        for (name, value) in [
            ("an id", LogicalValue::U64(1)),
            ("19 bytes", LogicalValue::Bytes(&short)),
        ] {
            for (side, start, end) in [
                (
                    "start",
                    TraversalBound::Included(value),
                    TraversalBound::Unbounded,
                ),
                (
                    "end",
                    TraversalBound::Unbounded,
                    TraversalBound::Included(value),
                ),
            ] {
                let result = snapshot.traverse(CfId::OutAdj, TraversalBounds { start, end });
                assert!(
                    matches!(result, Err(StorageError::Codec(_))),
                    "{name} as the {side}"
                );
            }
        }
    }

    #[test]
    fn neighbor_reads_are_ordered_by_type_then_edge_and_filtered_by_type() {
        let dir = ScratchDir::new();
        let database = Database::create(dir.store()).unwrap();
        let node = || database.create_node(vec![], PropMap::new()).unwrap();
        let [source, lonely, first, second, third] = [node(), node(), node(), node(), node()];
        let edge = |from, to, ty| {
            database
                .create_edge(from, to, RelTypeId(ty), PropMap::new())
                .unwrap()
        };
        let ninth = edge(source, first, 9);
        let early = edge(source, second, 3);
        let late = edge(source, third, 3);
        // An edge of another node, past the last one of `source` in key order.
        edge(first, source, 1);

        let view = database.snapshot_read().unwrap();
        let read =
            |node: NodeId, ty| crate::snapshot_out_raw(view.lease(), node.get(), ty).unwrap();
        let row = |edge: grax_core::EdgeId, to: NodeId, ty: u32| (edge.get(), to.get(), ty);
        assert_eq!(
            read(source, None),
            vec![
                row(early, second, 3),
                row(late, third, 3),
                row(ninth, first, 9)
            ]
        );
        assert_eq!(
            read(source, Some(3)),
            vec![row(early, second, 3), row(late, third, 3)]
        );
        assert_eq!(read(source, Some(9)), vec![row(ninth, first, 9)]);
        assert!(read(source, Some(5)).is_empty());
        assert!(read(lonely, None).is_empty());
        drop(view);

        assert_eq!(
            database.out_neighbors(source).unwrap(),
            vec![
                (early, second, RelTypeId(3)),
                (late, third, RelTypeId(3)),
                (ninth, first, RelTypeId(9)),
            ]
        );
        assert!(database.out_neighbors(lonely).unwrap().is_empty());
    }
}
