//! The owned snapshot: point reads, owned traversal, entry counts, stored-byte diagnostics and
//! family validation, all read through one lease's native snapshot.

use rocksdb::properties::{CUR_SIZE_ALL_MEM_TABLES, TOTAL_SST_FILES_SIZE};

use crate::{
    kv::{
        codec::LogicalValue,
        family::CfId,
        point::PointRead,
        traversal::{
            OwnedTraversal, SnapshotDiagnostics, SnapshotTraversal, TraversalBounds, TraversalEntry,
        },
    },
    StorageError,
};

use super::{
    bound_family, codec_error, io,
    lease::{LeasedIter, RocksSnapshotHandle},
    read::RocksValueGuard,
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
    )
}

/// A snapshot lease plus an opaque retention token `R` that every cursor it yields carries a clone
/// of, so the token stays alive for as long as any of them does. Dropping it gives up this share
/// of the lease and then the token; the native snapshot is released by whoever holds the last
/// share, so cursors keep reading after the snapshot they came from is gone.
pub(crate) struct RocksSnapshot<R> {
    handle: Option<RocksSnapshotHandle>,
    retention: Option<R>,
}

impl RocksSnapshot<()> {
    /// Takes one native snapshot of `owner`'s database.
    pub(super) fn begin(owner: &RocksDatabaseOwner) -> Self {
        Self::new(
            RocksSnapshotHandle::register(&owner.inner, &owner.leases),
            (),
        )
    }
}

impl<R> RocksSnapshot<R> {
    pub(crate) fn new(handle: RocksSnapshotHandle, retention: R) -> Self {
        Self {
            handle: Some(handle),
            retention: Some(retention),
        }
    }

    fn handle(&self) -> &RocksSnapshotHandle {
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

impl<R: Clone> RocksSnapshot<R> {
    fn retention(&self) -> R {
        self.retention
            .as_ref()
            .expect("snapshot retention accessed after release")
            .clone()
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
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let value = self.handle().get(family, key.as_bytes())?;
        Ok(value.map(RocksValueGuard))
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        self.handle().inspect(family, key.as_bytes(), inspect)
    }
}

/// An owned forward cursor over one family at one snapshot. `Send` and `'static`, and used by one
/// thread at a time. It gives up its iterator, then its lease share, then its token clone.
pub(crate) struct RocksTraversal<R> {
    iter: Option<LeasedIter>,
    scan: Scan,
    retention: Option<R>,
}

impl<R> OwnedTraversal for RocksTraversal<R> {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError> {
        self.iter
            .as_mut()
            .expect("traversal iterator accessed after release")
            .next_entry(&mut self.scan)
    }
}

impl<R> Drop for RocksTraversal<R> {
    fn drop(&mut self) {
        drop(self.iter.take());
        drop(self.retention.take());
    }
}

impl<R: Clone + Send + 'static> SnapshotTraversal for RocksSnapshot<R> {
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
        let scan = Scan::new(family, bounds)?;
        let iter = LeasedIter::open(self.handle(), family)?;
        Ok(RocksTraversal {
            iter: Some(iter),
            scan,
            retention: Some(self.retention()),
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
                .map_err(io)?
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
            assert_codec, collect_owned, commit_puts, expect_err, fresh_owner, native_snapshots,
            owner_without, raw_rows, reopen, samples, write_all_samples, Owned, ENTRY_COUNT,
            NODE_ID, SESSION_BLIND_PUT, SNAPSHOT_TRAVERSAL, STORED_BYTES,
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
        assert_eq!(rows.len(), 1);
        let key: &[u8; 20] = rows[0].0.as_slice().try_into().unwrap();
        assert_eq!(tables::split_out(key), (1, edge.get()));
        assert_eq!(rows[0].1, target.get().to_be_bytes());

        drop(cursor);
        drop(PathLock::acquire(&resolved).unwrap());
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
    fn snapshot_point_reads_cover_all_24_families_after_reopen() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        drop(owner);

        let owner = reopen(&dir);
        let snapshot = owner.begin_read().unwrap();
        let all = samples();
        assert_eq!(all.len(), 24);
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
    fn snapshot_traversal_supports_exactly_seventeen_families_with_their_stored_shape() {
        assert_eq!(SNAPSHOT_TRAVERSAL.len(), 17);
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
    fn family_stored_bytes_supports_exactly_eleven_families() {
        assert_eq!(STORED_BYTES.len(), 11);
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
    fn validate_family_accepts_all_24_families_and_names_a_family_the_store_lacks() {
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
}
