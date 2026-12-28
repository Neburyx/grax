//! Explicit snapshot-backed and transaction-local read products.

use std::{marker::PhantomData, rc::Rc};

use grax_core::{
    DatabaseId, EdgeId, EdgeSnapshot, LabelId, NodeId, NodeSnapshot, PropKeyId, RelTypeId,
    Reservation, Value,
};

use crate::{
    db::PoisonReason,
    kv::{
        codec::{Codec, CodecError, DecodedValue, LogicalValue},
        family::CfId,
        owner::AscendingReads,
        point::PointRead,
        SelectedLocalRead,
    },
    record::{self, EdgeRecord, NodeRecord},
    record_slots::RecordSlots,
    tables, CatalogRow, DictKind, Generation, IndexId, JobRecord, SnapshotLease, StorageError,
};

/// One owned point-in-time read product.
///
/// Every Phase R `Send + 'static` worker boundary takes this read product and no other. The
/// contract is exclusive movement to one owner; it makes no `Sync` or shared-use claim.
///
/// Every read through it sees one `commit_seq` and one logical state. The engine's physical-size
/// figures (stored bytes, live bytes, file counts) are read from the live engine and are outside
/// that claim.
pub struct SnapshotRead {
    /// Before the lease: its iterator goes first.
    run: AscendingReads,
    lease: SnapshotLease,
    records: RecordSlots,
}

// Outside `SnapshotRead`, so that the count adds nothing to its size.
#[cfg(any(test, feature = "fault-injection"))]
thread_local! {
    static NODE_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl SnapshotRead {
    pub(crate) fn new(lease: SnapshotLease) -> Self {
        Self {
            run: AscendingReads::default(),
            lease,
            records: RecordSlots::default(),
        }
    }

    /// Another reader of the same snapshot, to move to another thread: the same rows and the same
    /// one slot of `max_open_read_txns`, with record slots and an iterator of its own. The
    /// snapshot stays until the last of the readers, and of the cursors from them, has gone.
    pub fn fork(&self) -> Self {
        Self::new(self.lease.fork())
    }

    pub fn commit_seq(&self) -> Result<u64, StorageError> {
        meta_u64(&self.lease, tables::M_COMMIT_SEQ)
    }

    pub fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError> {
        read_node(&self.held(), id, db)
    }

    pub fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError> {
        read_edge(&self.held(), id, db)
    }

    pub fn node_count(&self) -> Result<u64, StorageError> {
        meta_u64(&self.lease, tables::M_NODE_COUNT)
    }

    pub fn edge_count(&self) -> Result<u64, StorageError> {
        meta_u64(&self.lease, tables::M_EDGE_COUNT)
    }

    pub fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
        read_u64(
            &self.lease,
            CfId::StatLabelCount,
            LogicalValue::U32(label.get()),
        )
    }

    pub fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        read_u64(
            &self.lease,
            CfId::StatReltypeCount,
            LogicalValue::U32(ty.get()),
        )
    }

    pub fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
        max_degree_upper_bound(&self.lease)
    }

    pub fn dict_id_raw(&self, kind: DictKind, name: &str) -> Result<Option<u32>, StorageError> {
        read_u32_optional(&self.lease, dict_forward(kind), LogicalValue::Utf8(name))
    }

    pub fn dict_name_raw(&self, kind: DictKind, id: u32) -> Result<Option<String>, StorageError> {
        read_utf8_optional(&self.lease, dict_reverse(kind), LogicalValue::U32(id))
    }

    pub fn index_job(&self, job_id: u32) -> Result<Option<JobRecord>, StorageError> {
        read_record(&self.lease, CfId::IndexJobs, LogicalValue::U32(job_id))
    }

    pub fn avg_degree(&self, ty: Option<RelTypeId>) -> Result<f64, StorageError> {
        avg_degree(
            self.node_count()?,
            match ty {
                Some(ty) => self.reltype_count(ty)?,
                None => self.edge_count()?,
            },
        )
    }

    pub(crate) fn lease(&self) -> &SnapshotLease {
        &self.lease
    }

    /// Whether the slots hold the record of node `id`: it was read a moment ago.
    pub(crate) fn holds_node(&self, id: u64) -> bool {
        self.records.holds(CfId::Nodes, id)
    }

    /// Keeps the record of a node a scan has read, for the property reads that follow; false if
    /// it is too long to keep.
    pub(crate) fn keep_node(&self, id: u64, bytes: &[u8]) -> bool {
        self.records.put(CfId::Nodes, id, bytes)
    }

    /// The node scan that was being read has ended.
    pub(crate) fn scan_ended(&self) {
        self.run.close();
    }

    /// Whether an iterator is open for ascending node reads.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn record_iterator_open_for_test(&self) -> bool {
        self.run.is_open()
    }

    /// The reader for a part of a node or relationship record, which keeps the record.
    pub(crate) fn records(&self) -> Records<'_> {
        Records {
            read: self,
            keep: true,
        }
    }

    /// The reader for a whole record, which uses a kept one.
    fn held(&self) -> Records<'_> {
        Records {
            read: self,
            keep: false,
        }
    }

    /// How many records the slots hold.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn records_held_for_test(&self) -> usize {
        self.records.len()
    }

    /// How many node records, on this thread, the slots did not have and the engine was asked
    /// for.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn node_reads_for_test(&self) -> u64 {
        NODE_READS.get()
    }

    pub(crate) fn forget_records(&self) {
        self.run.reset();
        self.records.clear();
    }
}

/// What the slots read from: the engine, with node records through the ascending run.
struct Running<'a>(&'a SnapshotRead);

impl PointRead for Running<'_> {
    type Guard = <SnapshotLease as PointRead>::Guard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.0.lease.point_get(family, key)
    }

    fn check_readable(&self) -> Result<(), StorageError> {
        self.0.lease.check_readable()
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if family == CfId::Nodes {
            NODE_READS.set(NODE_READS.get() + 1);
        }
        match family {
            CfId::Nodes => self.0.lease.inspect_ascending(&self.0.run, key, inspect),
            _ => self.0.lease.inspect_point(family, key, inspect),
        }
    }
}

pub(crate) struct Records<'a> {
    read: &'a SnapshotRead,
    keep: bool,
}

impl PointRead for Records<'_> {
    type Guard = <SnapshotLease as PointRead>::Guard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.read.lease.point_get(family, key)
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let (engine, slots) = (Running(self.read), &self.read.records);
        if self.keep {
            slots.inspect(&engine, family, key, inspect)
        } else {
            slots.lend(&engine, family, key, inspect)
        }
    }
}

/// A transaction-local read product borrowing one live write transaction.
///
/// It is deliberately `!Send` and `!Sync`, even when the selected write transaction happens to
/// provide stronger auto traits. A future selected transaction is known to be `!Sync`; local reads
/// therefore never acquire a false worker-mobility contract.
///
/// Every `LocalRead` is guarded -- there is no unguarded constructor. Sub-slice 4b's
/// original closed production audit found six internal storage-coordinator call sites (across
/// five functions) that had built one from a raw engine transaction with no `WriteTxn` to
/// draw a guard signal from; 4b converted all six to build an [`IndexJobRead`] instead, a narrower
/// type limited to exactly the index/job-catalog surface the audit found safe -- see its own doc
/// comment. That inventory has since been further reduced by later sub-slices converting some of
/// those original call sites off `IndexJobRead` entirely (Phase R Slice 5 sub-slice 5c, Stories 4
/// and 6, converting `apply_create_index`/`apply_drop_index`; sub-slice 5e Story 1, eliminating
/// `apply_reclaim_failed_generation`'s own two sites); the current live count is one call site in
/// one function (`run_index_job_segment_txn`); no test counts these call sites now, so this prose
/// is a hand-maintained statement and the source is authoritative.
pub struct LocalRead<'txn> {
    inner: SelectedLocalRead<'txn>,
    /// Consulted by every operation below at call time.
    ingest_active: &'txn std::cell::Cell<bool>,
    /// A reference to the *same* `poisoned` cell `WriteTxn::check_not_poisoned`/`commit()` already
    /// consult -- not a separate, mirrored flag, so there is exactly one source of truth for
    /// "which poison reason, if any." Only the counter-related reasons
    /// (`CounterFlushFailed`/`CounterResourceFailed`) and `PartialWrite` (a write that failed
    /// after staging a row, or incomplete bulk-ingest counters) block reads here.
    /// `WriteTooLarge` poisoning does not, unless a failed or skipped counter flush has since
    /// recorded its error as `PartialWrite`.
    poisoned: &'txn std::cell::RefCell<Option<PoisonReason>>,
    _not_send_or_sync: PhantomData<Rc<()>>,
}

impl<'txn> LocalRead<'txn> {
    /// Every operation on the returned handle refuses with a typed error for the exact duration of
    /// the originating transaction's active bulk-ingest interval, and permanently once that
    /// transaction is poisoned for a counter-related reason or a partial write -- used only by
    /// [`WriteTxn::local_read`]. A handle built before either condition starts is covered exactly
    /// the same as one built during it, because the check runs at each operation's call time, not
    /// at construction.
    pub(crate) fn new(
        inner: SelectedLocalRead<'txn>,
        ingest_active: &'txn std::cell::Cell<bool>,
        poisoned: &'txn std::cell::RefCell<Option<PoisonReason>>,
    ) -> Self {
        Self {
            inner,
            ingest_active,
            poisoned,
            _not_send_or_sync: PhantomData,
        }
    }

    /// Refuse with a typed, documented error while the originating transaction is actively
    /// bulk-ingesting, or once it is permanently poisoned for a counter-related reason or a partial
    /// write -- called by every operation below, at call time. This is an intentional strengthening over
    /// relying on whichever second table-open the active ingest batch happens to conflict with:
    /// every operation below returns the same typed error, not only the ones that would
    /// incidentally collide, and clearing the active interval never implies it is now safe to read a
    /// structurally-written-but-counter-incomplete transaction.
    pub(crate) fn check_ingest_policy(&self) -> Result<(), StorageError> {
        if self.ingest_active.get() {
            return Err(StorageError::BulkIngestActive);
        }
        if let Some(
            reason @ (PoisonReason::CounterFlushFailed(_)
            | PoisonReason::CounterResourceFailed(_)
            | PoisonReason::PartialWrite(_)),
        ) = self.poisoned.borrow().clone()
        {
            return Err(reason.into_error());
        }
        Ok(())
    }

    pub fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError> {
        self.check_ingest_policy()?;
        read_node(&self.inner, id, db)
    }

    pub fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError> {
        self.check_ingest_policy()?;
        read_edge(&self.inner, id, db)
    }

    pub fn node_count(&self) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        meta_u64(&self.inner, tables::M_NODE_COUNT)
    }

    pub fn edge_count(&self) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        meta_u64(&self.inner, tables::M_EDGE_COUNT)
    }

    pub fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        read_u64(
            &self.inner,
            CfId::StatLabelCount,
            LogicalValue::U32(label.get()),
        )
    }

    pub fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        read_u64(
            &self.inner,
            CfId::StatReltypeCount,
            LogicalValue::U32(ty.get()),
        )
    }

    pub fn dict_id_raw(&self, kind: DictKind, name: &str) -> Result<Option<u32>, StorageError> {
        self.check_ingest_policy()?;
        read_u32_optional(&self.inner, dict_forward(kind), LogicalValue::Utf8(name))
    }

    pub fn dict_name_raw(&self, kind: DictKind, id: u32) -> Result<Option<String>, StorageError> {
        self.check_ingest_policy()?;
        read_utf8_optional(&self.inner, dict_reverse(kind), LogicalValue::U32(id))
    }

    pub fn index_job(&self, job_id: u32) -> Result<Option<JobRecord>, StorageError> {
        self.check_ingest_policy()?;
        read_record(&self.inner, CfId::IndexJobs, LogicalValue::U32(job_id))
    }

    pub(crate) fn selected(&self) -> &SelectedLocalRead<'txn> {
        &self.inner
    }
}

/// A narrow, unguarded read capability limited to exactly the index/job-catalog surface the
/// closed production audit (sub-slice 4b) found safe to leave outside 4a's
/// `check_ingest_policy` guard: `index_catalog`/`index_job` never read
/// `DEGREE`/`STAT_RELTYPE_COUNT`-backed counter data, so they cannot observe a torn or
/// bulk-ingest-active view. Deliberately exposes **no other method** and no way to reach the
/// wrapped `SelectedLocalRead` (no `LocalRead::selected()` equivalent). Sub-slice 5e Story 1
/// removed the earlier `index_definition` method once its sole caller
/// (`apply_reclaim_failed_generation`) was converted to read through the already-neutral free
/// function `crate::read::index_definition` directly instead of constructing this type at all.
///
/// **What this closes, precisely:** every route through this type's own API -- UFCS, a method
/// reference taken as a value and called indirectly, a helper function that borrows `&Self`, an
/// alias/rename of `Self::new` -- is a compile error, because the forbidden methods simply do not
/// exist on this type. That is a real, permanent guarantee, not a heuristic, and it is what
/// replaced the source-scanning test sub-slice 4b's holistic review found could not be made
/// fail-closed against that class of ordinary Rust maintenance.
///
/// **What this does not close:** this type cannot restrict a caller that abandons it entirely and
/// reads through some *other* route to the same underlying transaction. The selected write session
/// implements the crate-visible `PointRead` trait directly, and `read.rs`'s low-level read
/// primitives (`meta_u64`, `read_u64`, `read_record`, ...) are `pub(crate) fn`s generic over
/// `&impl PointRead` -- so any code in this crate holding the same underlying read capability the
/// sole remaining `IndexJobRead` construction site holds for its own reads (`run_index_job_segment_txn`'s
/// own, neutral-session-backed via the selected write session's `local_read()` product accessor
/// since Phase R Slice 5 sub-slice 5d Story 7 -- sub-slice 5e Story 1 then removed the only other
/// construction sites, `apply_reclaim_failed_generation`'s own two raw-transaction-backed ones,
/// entirely, by converting that function to read through the already-neutral free functions/
/// `ddl_read_registered_job` instead of constructing this type at all) could, in principle, call
/// those primitives (or `PointRead`'s own methods) directly, bypassing
/// `IndexJobRead`/`LocalRead` alike. That gap is architecturally pre-existing (it predates 4a and
/// 4b) and is a known limitation, not closed here: doing so would require relocating
/// `LocalRead`'s guarded trait impls out of `lib.rs` into this module (Rust's visibility system cannot grant `lib.rs`
/// primitive access while denying sibling module `db.rs` the same access any other way) -- a
/// crate-wide refactor out of proportion to this sub-slice.
///
/// **A second, narrower limitation:** nothing checks that this type's own associated-item surface
/// has not grown. A syntax-level scan once did, and it could not see through a `macro_rules!`
/// expansion, a glob import, a generic alias or an associated-type projection; no such scan runs now,
/// so the surface is guarded by review alone.
pub(crate) struct IndexJobRead<'txn> {
    inner: SelectedLocalRead<'txn>,
}

/// `IndexJobRead`'s own three-item method surface (`new`/`index_catalog`/`index_job`) is a fixed,
/// independently-audited invariant established by sub-slice 4b's closed production audit, whose
/// audit compared this impl block's *items* structurally against an expected shape (no test
/// enforces that shape now). Sub-slice 5e Story 1 removed the earlier `index_definition`
/// method (narrowing the surface from four items to three, not widening it) once
/// `apply_reclaim_failed_generation` -- its sole caller -- was converted to read through the
/// already-neutral free function `crate::read::index_definition` directly instead. `index_catalog`
/// has a production caller as of Phase R Slice 5 sub-slice 5d Story 4, which reactivated it for
/// `db.rs`'s `create_segment_active_row` (`run_create_segment`'s own pre-mutation-batch
/// revalidation guard) -- it had been temporarily unused between sub-slice 5c Stories 4/6, which
/// converted `apply_create_index`/`apply_drop_index` to read `crate::read::index_catalog` directly,
/// and this story -- so the earlier impl-block-level `#[allow(dead_code)]` is no longer needed and
/// has been removed. (An earlier attempt to call `index_catalog` directly from inside
/// `run_create_segment`, alongside its own already-open `MutationBatch`, failed at runtime with
/// the selected backend's "table already opened" error, since a `MutationBatch` also opens
/// `index_catalog` as one of its own persistent fields; `create_segment_active_row` avoids this by
/// running the type-limited read to completion -- its own temporary `index_catalog` handle drops
/// when it returns -- *before* `run_index_job_segment_txn` opens the mutation batch at all, so the
/// two never coexist.)
impl<'txn> IndexJobRead<'txn> {
    pub(crate) fn new(inner: SelectedLocalRead<'txn>) -> Self {
        Self { inner }
    }

    pub(crate) fn index_catalog(
        &self,
        index_id: u32,
        generation: u32,
    ) -> Result<Option<CatalogRow>, StorageError> {
        index_catalog(&self.inner, index_id, generation)
    }

    pub(crate) fn index_job(&self, job_id: u32) -> Result<Option<JobRecord>, StorageError> {
        read_record(&self.inner, CfId::IndexJobs, LogicalValue::U32(job_id))
    }
}

const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<SnapshotRead>();

    trait AmbiguousIfImpl<A> {
        fn witness() {}
    }
    impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
    impl<T: ?Sized + Send + 'static> AmbiguousIfImpl<u8> for T {}
    let _ = <LocalRead<'static> as AmbiguousIfImpl<_>>::witness;
};

pub(crate) fn read_node(
    reader: &impl PointRead,
    id: NodeId,
    db: DatabaseId,
) -> Result<Option<NodeSnapshot>, StorageError> {
    reader.inspect_point(CfId::Nodes, LogicalValue::U64(id.get()), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let record: NodeRecord = record::decode(bytes)?;
        Ok(Some(NodeSnapshot {
            db,
            id,
            labels: record.labels,
            props: record.props,
        }))
    })
}

pub(crate) fn read_edge(
    reader: &impl PointRead,
    id: EdgeId,
    db: DatabaseId,
) -> Result<Option<EdgeSnapshot>, StorageError> {
    reader.inspect_point(CfId::Edges, LogicalValue::U64(id.get()), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let record: EdgeRecord = record::decode(bytes)?;
        Ok(Some(EdgeSnapshot {
            db,
            id,
            ty: record.ty,
            src: record.src,
            dst: record.dst,
            props: record.props,
        }))
    })
}

/// Whether a node has `label`: `None` when the node is absent.
pub(crate) fn read_node_has_label(
    reader: &impl PointRead,
    id: NodeId,
    label: LabelId,
) -> Result<Option<bool>, StorageError> {
    reader.inspect_point(CfId::Nodes, LogicalValue::U64(id.get()), |bytes| {
        bytes
            .map(|bytes| record::node_record_has_label(bytes, label))
            .transpose()
    })
}

/// One property of a node, decoding no other: `None` when the node is absent, `Some(None)` when it
/// has no such property.
pub(crate) fn read_node_property(
    reader: &impl PointRead,
    id: NodeId,
    key: PropKeyId,
) -> Result<Option<Option<Value>>, StorageError> {
    reader.inspect_point(CfId::Nodes, LogicalValue::U64(id.get()), |bytes| {
        bytes
            .map(|bytes| record::node_record_property(bytes, key))
            .transpose()
    })
}

/// As [`read_node_property`], for an edge.
pub(crate) fn read_edge_property(
    reader: &impl PointRead,
    id: EdgeId,
    key: PropKeyId,
) -> Result<Option<Option<Value>>, StorageError> {
    reader.inspect_point(CfId::Edges, LogicalValue::U64(id.get()), |bytes| {
        bytes
            .map(|bytes| record::edge_record_property(bytes, key))
            .transpose()
    })
}

/// Nonallocating sibling of [`read_node`] (Phase 5 Slice 06b, converted Phase R Slice 5 sub-slice
/// 5a): the same point fetch, but hands the producer-bounded guard bytes straight to
/// [`crate::record::node_record_extra_bytes`] so no labels/props are ever allocated. `None` when
/// absent, mirroring [`read_node`].
pub(crate) fn peek_node_extra_bytes(
    reader: &impl PointRead,
    id: NodeId,
) -> Result<Option<usize>, StorageError> {
    reader.inspect_point(CfId::Nodes, LogicalValue::U64(id.get()), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        Ok(Some(record::node_record_extra_bytes(bytes)?))
    })
}

/// Nonallocating sibling of [`read_edge`], as [`peek_node_extra_bytes`] but over the edge family and
/// [`crate::record::edge_record_extra_bytes`] (props-only cost).
pub(crate) fn peek_edge_extra_bytes(
    reader: &impl PointRead,
    id: EdgeId,
) -> Result<Option<usize>, StorageError> {
    reader.inspect_point(CfId::Edges, LogicalValue::U64(id.get()), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        Ok(Some(record::edge_record_extra_bytes(bytes)?))
    })
}

pub(crate) fn meta_u64(reader: &impl PointRead, key: &'static str) -> Result<u64, StorageError> {
    reader.inspect_point(CfId::Meta, LogicalValue::Utf8(key), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(0);
        };
        decode_meta_u64(key, bytes)
    })
}

/// Like [`meta_u64`], but an absent key is `Ok(None)` so it stays distinct from a stored `0`; the
/// open-time identity check needs to tell a missing schema version from a recorded zero.
pub(crate) fn meta_u64_optional(
    reader: &impl PointRead,
    key: &'static str,
) -> Result<Option<u64>, StorageError> {
    meta_present(reader, key, |bytes| decode_meta_u64(key, bytes))
}

fn decode_meta_u64(key: &'static str, bytes: &[u8]) -> Result<u64, StorageError> {
    match Codec::U64.decode(bytes) {
        Ok(DecodedValue::U64(value)) => Ok(value),
        Ok(_) => Err(StorageError::Codec(
            "u64 family decoded another logical kind".to_owned(),
        )),
        Err(CodecError::InvalidWidth { .. }) => {
            Err(StorageError::Corrupt(format!("meta[{key}] not 8 bytes")))
        }
        Err(error) => Err(StorageError::Codec(format!("{error:?}"))),
    }
}

/// Unlike [`meta_u64`], a missing key is `Ok(None)` rather than defaulting to `0` -- callers (the
/// open-time lineage UUID check) treat a missing UUID as corruption, not an absent counter.
pub(crate) fn meta_u128(
    reader: &impl PointRead,
    key: &'static str,
) -> Result<Option<u128>, StorageError> {
    reader.inspect_point(CfId::Meta, LogicalValue::Utf8(key), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let array: [u8; 16] = bytes
            .try_into()
            .map_err(|_| StorageError::Corrupt(format!("meta[{key}] not 16 bytes")))?;
        Ok(Some(u128::from_be_bytes(array)))
    })
}

/// A meta value decoded by `decode`, with an absent key reported as `Ok(None)` so it stays
/// distinct from any present value (unlike [`meta_u64`], which reads an absent key as `0`).
pub(crate) fn meta_present<T>(
    reader: &impl PointRead,
    key: &'static str,
    decode: impl FnOnce(&[u8]) -> Result<T, StorageError>,
) -> Result<Option<T>, StorageError> {
    reader.inspect_point(CfId::Meta, LogicalValue::Utf8(key), |bytes| {
        bytes.map(decode).transpose()
    })
}

pub(crate) fn read_u64(
    reader: &impl PointRead,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<u64, StorageError> {
    reader.inspect_point(family, key, |bytes| {
        let Some(bytes) = bytes else {
            return Ok(0);
        };
        match Codec::U64
            .decode(bytes)
            .map_err(|error| StorageError::Codec(format!("{error:?}")))?
        {
            DecodedValue::U64(value) => Ok(value),
            _ => Err(StorageError::Codec(
                "u64 family decoded another logical kind".to_owned(),
            )),
        }
    })
}

pub(crate) fn read_u32_optional(
    reader: &impl PointRead,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<Option<u32>, StorageError> {
    reader.inspect_point(family, key, |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        match Codec::U32
            .decode(bytes)
            .map_err(|error| StorageError::Codec(format!("{error:?}")))?
        {
            DecodedValue::U32(value) => Ok(Some(value)),
            _ => Err(StorageError::Codec(
                "u32 family decoded another logical kind".to_owned(),
            )),
        }
    })
}

pub(crate) fn read_utf8_optional(
    reader: &impl PointRead,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<Option<String>, StorageError> {
    reader.inspect_point(family, key, |bytes| {
        bytes
            .map(|bytes| {
                std::str::from_utf8(bytes)
                    .map(str::to_owned)
                    .map_err(|error| StorageError::Codec(error.to_string()))
            })
            .transpose()
    })
}

pub(crate) fn read_record<T: serde::de::DeserializeOwned>(
    reader: &impl PointRead,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<Option<T>, StorageError> {
    reader.inspect_point(family, key, |bytes| bytes.map(record::decode).transpose())
}

/// A CHARGED reverse-dictionary name read (Phase R Slice 5 sub-slice 5a Story 3, converting
/// `charged_name_at`): measure the raw stored UTF-8 byte length **before** copying, `try_grow` by
/// that length plus a fixed per-`String` overhead (A9 reserve-before-grow), then copy. `None` for
/// an unknown id (no charge).
pub(crate) fn charged_string(
    reader: &impl PointRead,
    family: CfId,
    key: LogicalValue<'_>,
    res: &mut Reservation,
) -> Result<Option<String>, StorageError> {
    reader.inspect_point(family, key, |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let s =
            std::str::from_utf8(bytes).map_err(|error| StorageError::Codec(error.to_string()))?;
        res.try_grow(s.len().saturating_add(std::mem::size_of::<String>()))?;
        Ok(Some(s.to_owned()))
    })
}

/// A CHARGED record decode (Phase R Slice 5 sub-slice 5a Story 3, converting `charged_decode_job`
/// and the raw decode inside `charged_index_state`): measure the raw encoded byte length **before**
/// decoding, `try_grow` by that length (a sound upper bound -- a postcard-decoded owned value never
/// exceeds its encoding), decode straight from the producer-bounded guard bytes, then let `project`
/// **consume** the decoded value into the `(U, retained_heap)` pair it actually returns -- so any
/// part of the decoded value `project` does not keep (e.g. `charged_index_state`'s whole
/// `CatalogRow`, once only its `Copy` `state` is projected out) is dropped *before* `shrink` runs,
/// never held alive past the charge that accounts for it. `None` for an absent key (no charge).
pub(crate) fn charged_record<T: serde::de::DeserializeOwned, U>(
    reader: &impl PointRead,
    family: CfId,
    key: LogicalValue<'_>,
    res: &mut Reservation,
    project: impl FnOnce(T) -> (U, usize),
) -> Result<Option<U>, StorageError> {
    reader.inspect_point(family, key, |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let raw_len = bytes.len();
        res.try_grow(raw_len)?;
        let value: T = record::decode(bytes)?;
        let (projected, retained) = project(value);
        res.shrink(raw_len.saturating_sub(retained));
        Ok(Some(projected))
    })
}

pub(crate) fn index_definition(
    reader: &impl PointRead,
    label: u32,
    prop: u32,
) -> Result<Option<(IndexId, Generation)>, StorageError> {
    let key = tables::k_index_def(label, prop);
    reader.inspect_point(
        CfId::IndexByDefinition,
        LogicalValue::Bytes(&key),
        |bytes| {
            let Some(bytes) = bytes else {
                return Ok(None);
            };
            let bytes: &[u8; 8] = bytes.try_into().map_err(|_| {
                StorageError::Codec("index_by_definition value is not 8 bytes".to_owned())
            })?;
            let (index_id, generation) = tables::split_gen(bytes);
            Ok(Some((IndexId(index_id), Generation(generation))))
        },
    )
}

pub(crate) fn index_catalog(
    reader: &impl PointRead,
    index_id: u32,
    generation: u32,
) -> Result<Option<CatalogRow>, StorageError> {
    let key = tables::k_gen(index_id, generation);
    read_record(reader, CfId::IndexCatalog, LogicalValue::Bytes(&key))
}

pub(crate) fn index_count(
    reader: &impl PointRead,
    family: CfId,
    index_id: u32,
    generation: u32,
) -> Result<u64, StorageError> {
    let key = tables::k_gen(index_id, generation);
    read_u64(reader, family, LogicalValue::Bytes(&key))
}

/// Read as bytes: a damaged count is only an estimate lost, not a reason to fail the store.
pub(crate) fn index_value_count(
    reader: &impl PointRead,
    index_id: u32,
    generation: u32,
    order_key: &[u8],
) -> Result<Option<u64>, StorageError> {
    let key = [&tables::k_gen(index_id, generation)[..], order_key].concat();
    reader.inspect_point(
        CfId::StatIndexValueCount,
        LogicalValue::Bytes(&key),
        |bytes| {
            Ok(bytes
                .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
                .map(u64::from_be_bytes)
                .filter(|count| *count > 0))
        },
    )
}

const fn dict_forward(kind: DictKind) -> CfId {
    match kind {
        DictKind::Label => CfId::LabelFwd,
        DictKind::RelType => CfId::ReltypeFwd,
        DictKind::PropKey => CfId::PropkeyFwd,
    }
}

pub(crate) const fn dict_reverse(kind: DictKind) -> CfId {
    match kind {
        DictKind::Label => CfId::LabelRev,
        DictKind::RelType => CfId::ReltypeRev,
        DictKind::PropKey => CfId::PropkeyRev,
    }
}

pub(crate) fn max_degree_upper_bound(reader: &impl PointRead) -> Result<u64, StorageError> {
    let baseline = meta_u64(reader, tables::M_MAX_DEGREE_BASELINE)?;
    let baseline_created = meta_u64(reader, tables::M_MAX_DEGREE_BASELINE_CREATED)?;
    let created_now = meta_u64(reader, tables::M_EDGES_CREATED)?;
    let Some(created_since) = created_now.checked_sub(baseline_created) else {
        debug_assert!(
            false,
            "M_EDGES_CREATED is below the published baseline anchor; the count never goes down, \
             so this is corrupt metadata"
        );
        return Ok(u64::MAX);
    };
    Ok(baseline.saturating_add(created_since.saturating_mul(2)))
}

fn avg_degree(nodes: u64, edges: u64) -> Result<f64, StorageError> {
    if nodes == 0 {
        Ok(0.0)
    } else {
        Ok(edges as f64 / nodes as f64)
    }
}
