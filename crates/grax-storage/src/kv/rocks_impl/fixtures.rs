//! Test support for the write path: initialized stores, raw column-family reads, literal family
//! sets that are deliberately independent of the production dispatch, and one sample row per family.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use grax_core::{LabelId, NodeId, PropKeyId, RelTypeId, Value};

use crate::{
    kv::{
        batch::MutationBatch,
        codec::LogicalValue,
        family::CfId,
        identity::{
            CompatibilityMismatch, DetectedIdentity, EngineIdentity, IntendedIdentity,
            LayoutFinding, RecordedEngine,
        },
        lifecycle::{DatabaseLifecycle, DatabaseTarget, DatabaseTargetKind},
        owner::{DatabaseOwner, InitializationSession},
        traversal::{OwnedTraversal, TraversalBound, TraversalBounds},
        write::WriteSession,
    },
    prop_index::{
        CatalogRow, Generation, IndexId, IndexJobId, IndexState, JobKind, JobRecord, JobStatus,
    },
    record::{self, EdgeRecord, NodeRecord},
    tables, StorageError,
};

use super::{
    definitions::{
        column_family_descriptors, column_family_name, default_resources, recovery_options,
        NativeDb, DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
    },
    lifecycle::RocksDatabaseLifecycle,
    scratch::{fabricate_store, ScratchDir},
    RocksDatabaseOwner, RocksInitializationSession,
};

/// The families the write session blind-puts.
pub(super) const SESSION_BLIND_PUT: [CfId; 12] = [
    CfId::Nodes,
    CfId::Meta,
    CfId::LabelFwd,
    CfId::LabelRev,
    CfId::ReltypeFwd,
    CfId::ReltypeRev,
    CfId::PropkeyFwd,
    CfId::PropkeyRev,
    CfId::IndexByDefinition,
    CfId::IndexCatalog,
    CfId::IndexJobs,
    CfId::IndexNextGeneration,
];

pub(super) const SESSION_BLIND_DELETE: [CfId; 2] = [CfId::IndexByDefinition, CfId::IndexJobs];

/// The families a mutation batch supports (the other seven fail closed).
pub(super) const BATCH_FAMILIES: [CfId; 18] = [
    CfId::Meta,
    CfId::Nodes,
    CfId::Edges,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::SelfLoopDegree,
    CfId::IndexByDefinition,
    CfId::IndexCatalog,
    CfId::PropIndex,
    CfId::StatIndexEntryCount,
    CfId::StatIndexDistinctCount,
    CfId::IndexJobs,
    CfId::StatIndexValueCount,
];

/// The families a core-only batch does not open.
pub(super) const BATCH_EXTENDED: [CfId; 9] = [
    CfId::LabelIndex,
    CfId::StatLabelCount,
    CfId::IndexByDefinition,
    CfId::IndexCatalog,
    CfId::PropIndex,
    CfId::StatIndexEntryCount,
    CfId::StatIndexDistinctCount,
    CfId::IndexJobs,
    CfId::StatIndexValueCount,
];

/// The families a local read cannot point-read (the other twenty can).
pub(super) const LOCAL_POINT_UNSUPPORTED: [CfId; 5] = [
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::PropIndex,
];

pub(super) const LOCAL_TRAVERSAL: [CfId; 8] = [
    CfId::OutAdj,
    CfId::InAdj,
    CfId::LabelIndex,
    CfId::Nodes,
    CfId::PropIndex,
    CfId::OutPair,
    CfId::Degree,
    CfId::SelfLoopDegree,
];

pub(super) const BATCH_TRAVERSAL: [CfId; 7] = [
    CfId::OutAdj,
    CfId::InAdj,
    CfId::LabelIndex,
    CfId::Nodes,
    CfId::PropIndex,
    CfId::IndexCatalog,
    CfId::IndexJobs,
];

/// The families a snapshot traversal supports (the other seven fail closed).
pub(super) const SNAPSHOT_TRAVERSAL: [CfId; 18] = [
    CfId::Meta,
    CfId::Nodes,
    CfId::Edges,
    CfId::LabelRev,
    CfId::ReltypeRev,
    CfId::PropkeyRev,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::StatReltypeCount,
    CfId::SelfLoopDegree,
    CfId::IndexByDefinition,
    CfId::IndexCatalog,
    CfId::PropIndex,
    CfId::IndexJobs,
    CfId::StatIndexValueCount,
];

/// The families a snapshot can count (the other ten fail closed).
pub(super) const ENTRY_COUNT: [CfId; 14] = [
    CfId::Nodes,
    CfId::Edges,
    CfId::LabelRev,
    CfId::ReltypeRev,
    CfId::PropkeyRev,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::SelfLoopDegree,
    CfId::IndexByDefinition,
];

/// The families whose stored bytes a snapshot reports (the other thirteen fail closed).
pub(super) const STORED_BYTES: [CfId; 12] = [
    CfId::Nodes,
    CfId::Edges,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::SelfLoopDegree,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::PropIndex,
    CfId::StatIndexValueCount,
];

/// Asserts at compile time that `$ty` does not implement `$bound`.
macro_rules! assert_not_impl {
    ($ty:ty: $bound:path) => {{
        trait AmbiguousIfImpl<A> {
            fn witness() {}
        }
        impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
        impl<T: ?Sized + $bound> AmbiguousIfImpl<u8> for T {}
        let _ = <$ty as AmbiguousIfImpl<_>>::witness;
    }};
}
pub(super) use assert_not_impl;

pub(super) fn resolve(path: &Path) -> DatabaseTarget {
    RocksDatabaseLifecycle::resolve_target(path).unwrap()
}

/// Asserts that `error` is the migration-required rejection of a layout finding: the RocksDB
/// build's intended identity, a directory target, no engine or schema observation, and exactly
/// `finding`.
pub(super) fn assert_layout_rejection(error: &StorageError, finding: LayoutFinding) {
    assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
    match error {
        StorageError::MigrationRequired {
            found,
            expected,
            compatibility,
        } => {
            assert_eq!((*found, *expected), (0, u64::from(tables::SCHEMA_VERSION)));
            assert_eq!(
                **compatibility,
                CompatibilityMismatch {
                    intended: IntendedIdentity {
                        engine: EngineIdentity::RocksDb,
                        schema: u64::from(tables::SCHEMA_VERSION),
                    },
                    detected: DetectedIdentity {
                        target_kind: Some(DatabaseTargetKind::Directory),
                        engine: RecordedEngine::NotRead,
                        schema: None,
                        layout: finding,
                    },
                }
            );
        }
        other => panic!("expected a migration-required rejection, found {other:?}"),
    }
}

pub(super) fn expect_err<T>(result: Result<T, impl Into<StorageError>>) -> StorageError {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => error.into(),
    }
}

/// Asserts that `result` failed with exactly the codec-class error `expected`.
pub(super) fn assert_codec(result: Result<impl Sized, StorageError>, expected: &str) {
    match result {
        Err(StorageError::Codec(text)) => assert_eq!(text, expected),
        Err(other) => panic!("expected a codec error, got {other:?}"),
        Ok(_) => panic!("expected the error {expected:?}, got success"),
    }
}

/// A new store holding the state fresh initialization produces: every family open and
/// `commit_seq` written as zero through one initialization commit.
pub(super) fn fresh_owner(dir: &ScratchDir) -> RocksDatabaseOwner {
    let owner = RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap();
    let session = RocksInitializationSession::begin(&owner).unwrap();
    for family in CfId::ALL {
        session.initialize_family(family).unwrap();
    }
    session
        .logical_put(
            CfId::Meta,
            LogicalValue::Utf8(tables::M_COMMIT_SEQ),
            LogicalValue::Bytes(&0u64.to_be_bytes()),
        )
        .unwrap();
    session.commit().unwrap();
    owner
}

/// An owner over a store fabricated without `family` and opened with that same family subset.
pub(super) fn owner_without(dir: &ScratchDir, family: CfId) -> RocksDatabaseOwner {
    let name = column_family_name(family);
    fabricate_store(&dir.store(), Some(name), None);
    let resources = default_resources();
    let descriptors: Vec<_> = column_family_descriptors(&resources)
        .into_iter()
        .filter(|descriptor| descriptor.name() != name)
        .collect();
    let inner = NativeDb::open_cf_descriptors(
        &recovery_options(DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &resources).unwrap(),
        dir.store(),
        descriptors,
    )
    .unwrap();
    RocksDatabaseOwner::from_native(inner, resources)
}

pub(super) fn reopen(dir: &ScratchDir) -> RocksDatabaseOwner {
    RocksDatabaseOwner::open(&resolve(&dir.store()), 0).unwrap()
}

/// A store whose flushed `Nodes` table files each have one corrupted byte, reopened so that reading
/// the damaged block is a genuine engine failure.
pub(super) fn damaged_nodes_store(dir: &ScratchDir) -> RocksDatabaseOwner {
    let owner = fresh_owner(dir);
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
    reopen(dir)
}

/// The engine's own count of native snapshots on the owner's database. A cross-check only: it is
/// not the lease count.
pub(super) fn native_snapshots(owner: &RocksDatabaseOwner) -> Option<u64> {
    owner
        .inner
        .property_int_value(rocksdb::properties::NUM_SNAPSHOTS.as_c_str())
        .unwrap()
}

/// A store holding one row for every family, whose lease releases record the engine's snapshot
/// count at the moment of release.
pub(super) fn watched_owner(dir: &ScratchDir) -> RocksDatabaseOwner {
    let owner = fresh_owner(dir);
    write_all_samples(&owner);
    owner.leases.trace.watch(Arc::clone(&owner.inner));
    owner
}

/// Every remaining entry of an owned cursor, as owned key and value bytes.
pub(super) fn collect_owned(cursor: &mut impl OwnedTraversal) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    while let Some(entry) = cursor.next_entry().unwrap() {
        rows.push((entry.key().to_vec(), entry.value().to_vec()));
    }
    rows
}

pub(super) fn raw_rows(db: &NativeDb, family: CfId) -> Vec<(Vec<u8>, Vec<u8>)> {
    let handle = db.cf_handle(column_family_name(family)).unwrap();
    db.iterator_cf(&handle, rocksdb::IteratorMode::Start)
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

pub(super) fn raw_get(db: &NativeDb, family: CfId, key: &[u8]) -> Option<Vec<u8>> {
    let handle = db.cf_handle(column_family_name(family)).unwrap();
    db.get_cf(&handle, key).unwrap()
}

pub(super) fn raw_put(db: &NativeDb, family: CfId, key: &[u8], value: &[u8]) {
    let handle = db.cf_handle(column_family_name(family)).unwrap();
    db.put_cf(&handle, key, value).unwrap();
}

/// Writes one row into the `default` family, which Grax itself never writes.
pub(super) fn raw_default_put(db: &NativeDb, key: &[u8], value: &[u8]) {
    db.put(key, value).unwrap();
}

/// Every row of the `default` family.
pub(super) fn raw_default_rows(db: &NativeDb) -> Vec<(Vec<u8>, Vec<u8>)> {
    db.iterator(rocksdb::IteratorMode::Start)
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

pub(super) fn raw_delete(db: &NativeDb, family: CfId, key: &[u8]) {
    let handle = db.cf_handle(column_family_name(family)).unwrap();
    db.delete_cf(&handle, key).unwrap();
}

pub(super) fn stored_commit_seq(db: &NativeDb) -> Option<u64> {
    raw_get(db, CfId::Meta, tables::M_COMMIT_SEQ.as_bytes())
        .map(|bytes| u64::from_be_bytes(bytes.try_into().unwrap()))
}

/// An owned logical key or value.
#[derive(Clone)]
pub(super) enum Owned {
    U32(u32),
    U64(u64),
    Utf8(&'static str),
    Unit,
    Bytes(Vec<u8>),
}

impl Owned {
    pub(super) fn logical(&self) -> LogicalValue<'_> {
        match self {
            Self::U32(value) => LogicalValue::U32(*value),
            Self::U64(value) => LogicalValue::U64(*value),
            Self::Utf8(value) => LogicalValue::Utf8(value),
            Self::Unit => LogicalValue::Unit,
            Self::Bytes(value) => LogicalValue::Bytes(value),
        }
    }

    /// A well-formed key of the same kind that no sample wrote.
    pub(super) fn missing(&self) -> Self {
        match self {
            Self::U32(value) => Self::U32(value.wrapping_add(1)),
            Self::U64(value) => Self::U64(value.wrapping_add(1)),
            Self::Utf8(_) => Self::Utf8("absent"),
            Self::Unit => Self::Unit,
            Self::Bytes(value) => {
                let mut bytes = value.clone();
                if let Some(last) = bytes.last_mut() {
                    *last ^= 0xFF;
                }
                Self::Bytes(bytes)
            }
        }
    }

    /// The bytes the family's codec must produce, spelled out independently of it.
    pub(super) fn expected_bytes(&self) -> Vec<u8> {
        match self {
            Self::U32(value) => value.to_be_bytes().to_vec(),
            Self::U64(value) => value.to_be_bytes().to_vec(),
            Self::Utf8(value) => value.as_bytes().to_vec(),
            Self::Unit => Vec::new(),
            Self::Bytes(value) => value.clone(),
        }
    }
}

/// One row for one family, with the key and value bytes expected on disk.
pub(super) struct Sample {
    pub(super) family: CfId,
    pub(super) key: Owned,
    pub(super) value: Owned,
    pub(super) raw_key: Vec<u8>,
    pub(super) raw_value: Vec<u8>,
}

impl Sample {
    fn new(family: CfId, key: Owned, value: Owned) -> Self {
        Self {
            family,
            raw_key: key.expected_bytes(),
            raw_value: value.expected_bytes(),
            key,
            value,
        }
    }
}

pub(super) const NODE_ID: u64 = 0x0102_0304_0506_0708;
pub(super) const EDGE_ID: u64 = 0x1112_1314_1516_1718;

pub(super) fn node_record() -> NodeRecord {
    NodeRecord {
        labels: vec![LabelId(2)],
        props: BTreeMap::from([(PropKeyId(3), Value::Str("value".into()))]),
    }
}

pub(super) fn edge_record() -> EdgeRecord {
    EdgeRecord {
        src: NodeId(NODE_ID),
        dst: NodeId(9),
        ty: RelTypeId(4),
        props: BTreeMap::from([(PropKeyId(3), Value::Str("edge".into()))]),
    }
}

pub(super) fn catalog_row() -> CatalogRow {
    CatalogRow {
        state: IndexState::Building,
        error: None,
        watermark: Some(9),
        job_id: Some(IndexJobId(5)),
    }
}

pub(super) fn job_record() -> JobRecord {
    JobRecord {
        kind: JobKind::Create,
        index_id: IndexId(4),
        generation: Generation(1),
        label: LabelId(2),
        prop: PropKeyId(3),
        status: JobStatus::Building,
        error: None,
        progress: Some(7),
    }
}

/// One row for each of the 25 families, in inventory order: real record, catalog and job
/// encodings for the four postcard families and the composite-key helpers for the rest.
pub(super) fn samples() -> Vec<Sample> {
    let bytes = |value: &[u8]| Owned::Bytes(value.to_vec());
    vec![
        Sample::new(CfId::Meta, Owned::Utf8("blob"), bytes(b"meta")),
        Sample::new(
            CfId::Nodes,
            Owned::U64(NODE_ID),
            bytes(&record::encode(&node_record()).unwrap()),
        ),
        Sample::new(
            CfId::Edges,
            Owned::U64(EDGE_ID),
            bytes(&record::encode(&edge_record()).unwrap()),
        ),
        Sample::new(
            CfId::LabelFwd,
            Owned::Utf8("Label"),
            Owned::U32(0x0102_0304),
        ),
        Sample::new(
            CfId::LabelRev,
            Owned::U32(0x0A0B_0C0D),
            Owned::Utf8("Label"),
        ),
        Sample::new(
            CfId::ReltypeFwd,
            Owned::Utf8("TYPE"),
            Owned::U32(0x1112_1314),
        ),
        Sample::new(
            CfId::ReltypeRev,
            Owned::U32(0x1A1B_1C1D),
            Owned::Utf8("TYPE"),
        ),
        Sample::new(
            CfId::PropkeyFwd,
            Owned::Utf8("prop"),
            Owned::U32(0x2122_2324),
        ),
        Sample::new(
            CfId::PropkeyRev,
            Owned::U32(0x2A2B_2C2D),
            Owned::Utf8("prop"),
        ),
        Sample::new(
            CfId::OutAdj,
            bytes(&tables::k_out(NODE_ID, 0x0304_0506, EDGE_ID)),
            Owned::U64(0x3132_3334_3536_3738),
        ),
        Sample::new(
            CfId::InAdj,
            bytes(&tables::k_out(9, 0x0304_0506, EDGE_ID)),
            Owned::U64(NODE_ID),
        ),
        Sample::new(
            CfId::OutPair,
            bytes(&tables::k_pair(NODE_ID, 9, 0x0304_0506, EDGE_ID)),
            Owned::Unit,
        ),
        Sample::new(
            CfId::LabelIndex,
            bytes(&tables::k_label(0x0506_0708, NODE_ID)),
            Owned::Unit,
        ),
        Sample::new(
            CfId::Degree,
            bytes(&tables::k_degree(NODE_ID, 1, 0x0304_0506)),
            Owned::U64(12),
        ),
        Sample::new(
            CfId::StatLabelCount,
            Owned::U32(0x4142_4344),
            Owned::U64(0x4546_4748_494A_4B4C),
        ),
        Sample::new(
            CfId::StatReltypeCount,
            Owned::U32(0x5152_5354),
            Owned::U64(0x5556_5758_595A_5B5C),
        ),
        Sample::new(
            CfId::SelfLoopDegree,
            bytes(&tables::k_node_ty(NODE_ID, 0x0304_0506)),
            Owned::U64(15),
        ),
        Sample::new(
            CfId::IndexByDefinition,
            bytes(&tables::k_index_def(2, 3)),
            bytes(&tables::k_gen(4, 1)),
        ),
        Sample::new(
            CfId::IndexCatalog,
            bytes(&tables::k_gen(4, 1)),
            bytes(&record::encode(&catalog_row()).unwrap()),
        ),
        Sample::new(
            CfId::PropIndex,
            Owned::Bytes(tables::k_prop_index(4, 1, b"order-key", NODE_ID)),
            Owned::Unit,
        ),
        Sample::new(
            CfId::IndexNextGeneration,
            Owned::U32(0x6162_6364),
            Owned::U32(0x6566_6768),
        ),
        Sample::new(
            CfId::StatIndexEntryCount,
            bytes(&tables::k_gen(4, 1)),
            Owned::U64(16),
        ),
        Sample::new(
            CfId::StatIndexDistinctCount,
            bytes(&tables::k_gen(4, 2)),
            Owned::U64(17),
        ),
        Sample::new(
            CfId::IndexJobs,
            Owned::U32(0x7172_7374),
            bytes(&record::encode(&job_record()).unwrap()),
        ),
        Sample::new(
            CfId::StatIndexValueCount,
            Owned::Bytes([&tables::k_gen(4, 3)[..], b"order-key"].concat()),
            Owned::U64(18),
        ),
    ]
}

/// Writes every sample through the write path, the session's twelve families through the session
/// and the remaining thirteen through a mutation batch, and commits once. Returns the commit
/// sequence.
pub(super) fn write_all_samples(owner: &RocksDatabaseOwner) -> u64 {
    let session = owner.begin_write().unwrap();
    for sample in samples()
        .iter()
        .filter(|sample| SESSION_BLIND_PUT.contains(&sample.family))
    {
        session
            .blind_put(sample.family, sample.key.logical(), sample.value.logical())
            .unwrap();
    }
    {
        let mut batch = session.mutation_batch().unwrap();
        for sample in samples()
            .iter()
            .filter(|sample| !SESSION_BLIND_PUT.contains(&sample.family))
        {
            batch
                .blind_put(sample.family, sample.key.logical(), sample.value.logical())
                .unwrap();
        }
    }
    session.commit().unwrap()
}

/// Commits `rows` through one mutation batch and returns the commit sequence.
pub(super) fn commit_puts(owner: &RocksDatabaseOwner, rows: &[(CfId, Owned, Owned)]) -> u64 {
    let session = owner.begin_write().unwrap();
    {
        let mut batch = session.mutation_batch().unwrap();
        for (family, key, value) in rows {
            batch
                .blind_put(*family, key.logical(), value.logical())
                .unwrap();
        }
    }
    session.commit().unwrap()
}

/// Commits `puts` and `deletes` in one write, each through the path its family takes: the session
/// itself for its own families, a mutation batch for the rest. Returns the commit sequence.
pub(super) fn commit_changes(
    owner: &RocksDatabaseOwner,
    puts: &[(CfId, Owned, Owned)],
    deletes: &[(CfId, Owned)],
) -> u64 {
    let session = owner.begin_write().unwrap();
    for (family, key, value) in puts {
        if SESSION_BLIND_PUT.contains(family) {
            session
                .blind_put(*family, key.logical(), value.logical())
                .unwrap();
        }
    }
    for (family, key) in deletes {
        if SESSION_BLIND_DELETE.contains(family) {
            session.blind_delete(*family, key.logical()).unwrap();
        }
    }
    {
        let mut batch = session.mutation_batch().unwrap();
        for (family, key, value) in puts {
            if !SESSION_BLIND_PUT.contains(family) {
                batch
                    .blind_put(*family, key.logical(), value.logical())
                    .unwrap();
            }
        }
        for (family, key) in deletes {
            if !SESSION_BLIND_DELETE.contains(family) {
                batch.blind_delete(*family, key.logical()).unwrap();
            }
        }
    }
    session.commit().unwrap()
}

/// One range read back from stored rows: what it shows, its inclusive ends (`None` is unbounded)
/// and which of the rows, in key order, fall inside it.
pub(super) type RangeCase = (
    &'static str,
    Option<Owned>,
    Option<Owned>,
    std::ops::Range<usize>,
);

pub(super) fn case_bounds<'a>(
    start: &'a Option<Owned>,
    end: &'a Option<Owned>,
) -> TraversalBounds<'a> {
    let bound = |edge: &'a Option<Owned>| match edge {
        Some(key) => TraversalBound::Included(key.logical()),
        None => TraversalBound::Unbounded,
    };
    TraversalBounds {
        start: bound(start),
        end: bound(end),
    }
}

/// What a cursor over `rows` yields.
pub(super) fn stored_rows(rows: &[(Owned, Owned)]) -> Vec<(Vec<u8>, Vec<u8>)> {
    rows.iter()
        .map(|(key, value)| (key.expected_bytes(), value.expected_bytes()))
        .collect()
}

/// The ranges a keyed family is read with. `rows` holds at least four rows in key order, so each
/// narrowed range has a row on both sides of it; `gap` lies between two neighbouring keys.
pub(super) fn ranges_over(rows: &[(Owned, Owned)], gap: (Owned, Owned)) -> Vec<RangeCase> {
    let count = rows.len();
    assert!(count >= 4, "too few rows to surround a range");
    let key = |at: usize| Some(rows[at].0.clone());
    vec![
        ("unbounded", None, None, 0..count),
        ("first to last key", key(0), key(count - 1), 0..count),
        ("inner keys", key(1), key(count - 2), 1..count - 1),
        ("one key", key(1), key(1), 1..2),
        ("a gap", Some(gap.0), Some(gap.1), 0..0),
    ]
}
