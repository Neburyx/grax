//! Test support for the write path: initialized stores, raw column-family reads, literal family
//! sets that are deliberately independent of the production dispatch, and one sample row per family.

use std::{collections::BTreeMap, path::Path};

use grax_core::{LabelId, NodeId, PropKeyId, RelTypeId, Value};

use crate::{
    kv::{
        batch::MutationBatch,
        codec::LogicalValue,
        family::CfId,
        lifecycle::{DatabaseLifecycle, DatabaseTarget},
        owner::InitializationSession,
        write::WriteSession,
    },
    prop_index::{
        CatalogRow, Generation, IndexId, IndexJobId, IndexState, JobKind, JobRecord, JobStatus,
    },
    record::{self, EdgeRecord, NodeRecord},
    tables, StorageError,
};

use super::{
    definitions::{column_family_name, NativeDb},
    lifecycle::RocksDatabaseLifecycle,
    scratch::ScratchDir,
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
pub(super) const BATCH_FAMILIES: [CfId; 17] = [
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
];

/// The families a core-only batch does not open.
pub(super) const BATCH_EXTENDED: [CfId; 8] = [
    CfId::LabelIndex,
    CfId::StatLabelCount,
    CfId::IndexByDefinition,
    CfId::IndexCatalog,
    CfId::PropIndex,
    CfId::StatIndexEntryCount,
    CfId::StatIndexDistinctCount,
    CfId::IndexJobs,
];

/// The families a local read cannot point-read (the other nineteen can).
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

pub(super) fn resolve(path: &Path) -> DatabaseTarget {
    RocksDatabaseLifecycle::resolve_target(path).unwrap()
}

pub(super) fn expect_err<T>(result: Result<T, StorageError>) -> StorageError {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => error,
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

pub(super) fn reopen(dir: &ScratchDir) -> RocksDatabaseOwner {
    RocksDatabaseOwner::open(&resolve(&dir.store()), 0).unwrap()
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

    /// The bytes the family's codec must produce, spelled out independently of it.
    fn expected_bytes(&self) -> Vec<u8> {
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

/// One row for each of the 24 families, in inventory order: real record, catalog and job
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
    ]
}

/// Writes every sample through the write path, the session's twelve families through the session
/// and the remaining twelve through a mutation batch, and commits once. Returns the commit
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
