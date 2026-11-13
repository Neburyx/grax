use redb::{ReadableTableMetadata, TableDefinition, WriteTransaction};
use rocksdb_spike_workload::{KeyShape, Manifest, TableRole, TableSpec, ValueShape};

pub(crate) const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
pub(crate) const NODES: TableDefinition<u64, &[u8]> = TableDefinition::new("nodes");
pub(crate) const EDGES: TableDefinition<u64, &[u8]> = TableDefinition::new("edges");
pub(crate) const LABEL_FWD: TableDefinition<&str, u32> = TableDefinition::new("label_fwd");
pub(crate) const LABEL_REV: TableDefinition<u32, &str> = TableDefinition::new("label_rev");
pub(crate) const RELTYPE_FWD: TableDefinition<&str, u32> = TableDefinition::new("reltype_fwd");
pub(crate) const RELTYPE_REV: TableDefinition<u32, &str> = TableDefinition::new("reltype_rev");
pub(crate) const PROPKEY_FWD: TableDefinition<&str, u32> = TableDefinition::new("propkey_fwd");
pub(crate) const PROPKEY_REV: TableDefinition<u32, &str> = TableDefinition::new("propkey_rev");
pub(crate) const OUT_ADJ: TableDefinition<&[u8; 20], u64> = TableDefinition::new("out_adj");
pub(crate) const IN_ADJ: TableDefinition<&[u8; 20], u64> = TableDefinition::new("in_adj");
pub(crate) const OUT_PAIR: TableDefinition<&[u8; 28], ()> = TableDefinition::new("out_pair");
pub(crate) const LABEL_INDEX: TableDefinition<&[u8; 12], ()> = TableDefinition::new("label_index");
pub(crate) const DEGREE: TableDefinition<&[u8; 13], u64> = TableDefinition::new("degree");
pub(crate) const STAT_LABEL_COUNT: TableDefinition<u32, u64> =
    TableDefinition::new("stat_label_count");
pub(crate) const STAT_RELTYPE_COUNT: TableDefinition<u32, u64> =
    TableDefinition::new("stat_reltype_count");
pub(crate) const SELF_LOOP_DEGREE: TableDefinition<&[u8; 12], u64> =
    TableDefinition::new("self_loop_degree");
pub(crate) const INDEX_BY_DEFINITION: TableDefinition<&[u8; 8], &[u8; 8]> =
    TableDefinition::new("index_by_definition");
pub(crate) const INDEX_CATALOG: TableDefinition<&[u8; 8], &[u8]> =
    TableDefinition::new("index_catalog");
pub(crate) const PROP_INDEX: TableDefinition<&[u8], ()> = TableDefinition::new("prop_index");
pub(crate) const INDEX_NEXT_GENERATION: TableDefinition<u32, u32> =
    TableDefinition::new("index_next_generation");
pub(crate) const STAT_INDEX_ENTRY_COUNT: TableDefinition<&[u8; 8], u64> =
    TableDefinition::new("stat_index_entry_count");
pub(crate) const STAT_INDEX_DISTINCT_COUNT: TableDefinition<&[u8; 8], u64> =
    TableDefinition::new("stat_index_distinct_count");
pub(crate) const INDEX_JOBS: TableDefinition<u32, &[u8]> = TableDefinition::new("index_jobs");

pub(crate) const M_NEXT_NODE: &str = "next_node_id";
pub(crate) const M_NODE_COUNT: &str = "stat_node_count";
pub(crate) const M_NEXT_EDGE: &str = "next_edge_id";
pub(crate) const M_EDGE_COUNT: &str = "stat_edge_count";
pub(crate) const M_COMMIT_SEQ: &str = "commit_seq";
pub(crate) const M_SCHEMA_VERSION: &str = "schema_version";
pub(crate) const M_UUID: &str = "uuid";
pub(crate) const M_NEXT_LABEL: &str = "next_label_id";
pub(crate) const M_NEXT_RELTYPE: &str = "next_reltype_id";
pub(crate) const M_NEXT_PROPKEY: &str = "next_propkey_id";
pub(crate) const M_NEXT_INDEX: &str = "next_index_id";
pub(crate) const M_NEXT_INDEX_JOB: &str = "next_index_job_id";
pub(crate) const M_MAX_DEGREE_UPPER_BOUND: &str = "stat_max_degree_upper_bound";

pub(crate) fn validate_mapping(manifest: &Manifest) -> Result<(), String> {
    let mapping = mapping();
    if manifest.schema != mapping {
        return Err("redb adapter table mapping disagrees with the frozen 24-table schema".into());
    }
    Ok(())
}

fn mapping() -> Vec<TableSpec> {
    use TableRole::*;
    vec![
        spec("meta", KeyShape::Utf8, ValueShape::Bytes, Metadata),
        spec("nodes", KeyShape::U64, ValueShape::Bytes, NodeRecord),
        spec("edges", KeyShape::U64, ValueShape::Bytes, EdgeRecord),
        spec(
            "label_fwd",
            KeyShape::Utf8,
            ValueShape::U32,
            DictionaryForward,
        ),
        spec(
            "label_rev",
            KeyShape::U32,
            ValueShape::Utf8,
            DictionaryReverse,
        ),
        spec(
            "reltype_fwd",
            KeyShape::Utf8,
            ValueShape::U32,
            DictionaryForward,
        ),
        spec(
            "reltype_rev",
            KeyShape::U32,
            ValueShape::Utf8,
            DictionaryReverse,
        ),
        spec(
            "propkey_fwd",
            KeyShape::Utf8,
            ValueShape::U32,
            DictionaryForward,
        ),
        spec(
            "propkey_rev",
            KeyShape::U32,
            ValueShape::Utf8,
            DictionaryReverse,
        ),
        spec("out_adj", KeyShape::Bytes20, ValueShape::U64, OutAdjacency),
        spec("in_adj", KeyShape::Bytes20, ValueShape::U64, InAdjacency),
        spec(
            "out_pair",
            KeyShape::Bytes28,
            ValueShape::Unit,
            EndpointPair,
        ),
        spec(
            "label_index",
            KeyShape::Bytes12,
            ValueShape::Unit,
            LabelIndex,
        ),
        spec("degree", KeyShape::Bytes13, ValueShape::U64, Degree),
        spec(
            "stat_label_count",
            KeyShape::U32,
            ValueShape::U64,
            LabelStatistic,
        ),
        spec(
            "stat_reltype_count",
            KeyShape::U32,
            ValueShape::U64,
            ReltypeStatistic,
        ),
        spec(
            "self_loop_degree",
            KeyShape::Bytes12,
            ValueShape::U64,
            SelfLoop,
        ),
        spec(
            "index_by_definition",
            KeyShape::Bytes8,
            ValueShape::Bytes8,
            IndexDefinition,
        ),
        spec(
            "index_catalog",
            KeyShape::Bytes8,
            ValueShape::Bytes,
            IndexCatalog,
        ),
        spec(
            "prop_index",
            KeyShape::VariableBytes,
            ValueShape::Unit,
            PropertyIndex,
        ),
        spec(
            "index_next_generation",
            KeyShape::U32,
            ValueShape::U32,
            IndexGeneration,
        ),
        spec(
            "stat_index_entry_count",
            KeyShape::Bytes8,
            ValueShape::U64,
            IndexEntryStatistic,
        ),
        spec(
            "stat_index_distinct_count",
            KeyShape::Bytes8,
            ValueShape::U64,
            IndexDistinctStatistic,
        ),
        spec("index_jobs", KeyShape::U32, ValueShape::Bytes, IndexJobs),
    ]
}

fn spec(name: &str, key: KeyShape, value: ValueShape, role: TableRole) -> TableSpec {
    TableSpec {
        name: name.to_owned(),
        key,
        value,
        role,
    }
}

pub(crate) fn init_all(write: &WriteTransaction) -> Result<(), String> {
    macro_rules! open {
        ($definition:expr) => {
            write
                .open_table($definition)
                .map_err(error)?
                .len()
                .map_err(error)?
        };
    }
    let counts = [
        open!(META),
        open!(NODES),
        open!(EDGES),
        open!(LABEL_FWD),
        open!(LABEL_REV),
        open!(RELTYPE_FWD),
        open!(RELTYPE_REV),
        open!(PROPKEY_FWD),
        open!(PROPKEY_REV),
        open!(OUT_ADJ),
        open!(IN_ADJ),
        open!(OUT_PAIR),
        open!(LABEL_INDEX),
        open!(DEGREE),
        open!(STAT_LABEL_COUNT),
        open!(STAT_RELTYPE_COUNT),
        open!(SELF_LOOP_DEGREE),
        open!(INDEX_BY_DEFINITION),
        open!(INDEX_CATALOG),
        open!(PROP_INDEX),
        open!(INDEX_NEXT_GENERATION),
        open!(STAT_INDEX_ENTRY_COUNT),
        open!(STAT_INDEX_DISTINCT_COUNT),
        open!(INDEX_JOBS),
    ];
    if counts.iter().any(|count| *count != 0) {
        return Err("new redb schema contains a non-empty table".into());
    }
    Ok(())
}

pub(crate) fn read_meta<T>(table: &T, key: &'static str) -> Result<u64, String>
where
    T: redb::ReadableTable<&'static str, &'static [u8]>,
{
    let value = table
        .get(key)
        .map_err(error)?
        .ok_or_else(|| format!("required metadata {key:?} is missing"))?;
    let bytes: [u8; 8] = value
        .value()
        .try_into()
        .map_err(|_| format!("metadata {key:?} is not eight bytes"))?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn write_meta(
    table: &mut redb::Table<&'static str, &'static [u8]>,
    key: &'static str,
    value: u64,
) -> Result<(), String> {
    table
        .insert(key, value.to_be_bytes().as_slice())
        .map_err(error)?;
    Ok(())
}

pub(crate) fn write_meta_u128(
    table: &mut redb::Table<&'static str, &'static [u8]>,
    key: &'static str,
    value: u128,
) -> Result<(), String> {
    table
        .insert(key, value.to_be_bytes().as_slice())
        .map_err(error)?;
    Ok(())
}

pub(crate) fn error(error: impl std::fmt::Display) -> String {
    error.to_string()
}
