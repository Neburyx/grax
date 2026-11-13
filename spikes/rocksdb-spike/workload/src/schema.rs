use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyShape {
    Utf8,
    U64,
    U32,
    Bytes8,
    Bytes12,
    Bytes13,
    Bytes20,
    Bytes28,
    VariableBytes,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueShape {
    Bytes,
    Utf8,
    U64,
    U32,
    Bytes8,
    Unit,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableRole {
    Metadata,
    NodeRecord,
    EdgeRecord,
    DictionaryForward,
    DictionaryReverse,
    OutAdjacency,
    InAdjacency,
    EndpointPair,
    LabelIndex,
    Degree,
    LabelStatistic,
    ReltypeStatistic,
    SelfLoop,
    IndexDefinition,
    IndexCatalog,
    PropertyIndex,
    IndexGeneration,
    IndexEntryStatistic,
    IndexDistinctStatistic,
    IndexJobs,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TableSpec {
    pub name: String,
    pub key: KeyShape,
    pub value: ValueShape,
    pub role: TableRole,
}

macro_rules! table {
    ($name:literal, $key:ident, $value:ident, $role:ident) => {
        TableSpec {
            name: $name.to_string(),
            key: KeyShape::$key,
            value: ValueShape::$value,
            role: TableRole::$role,
        }
    };
}

pub fn production_schema() -> Vec<TableSpec> {
    vec![
        table!("meta", Utf8, Bytes, Metadata),
        table!("nodes", U64, Bytes, NodeRecord),
        table!("edges", U64, Bytes, EdgeRecord),
        table!("label_fwd", Utf8, U32, DictionaryForward),
        table!("label_rev", U32, Utf8, DictionaryReverse),
        table!("reltype_fwd", Utf8, U32, DictionaryForward),
        table!("reltype_rev", U32, Utf8, DictionaryReverse),
        table!("propkey_fwd", Utf8, U32, DictionaryForward),
        table!("propkey_rev", U32, Utf8, DictionaryReverse),
        table!("out_adj", Bytes20, U64, OutAdjacency),
        table!("in_adj", Bytes20, U64, InAdjacency),
        table!("out_pair", Bytes28, Unit, EndpointPair),
        table!("label_index", Bytes12, Unit, LabelIndex),
        table!("degree", Bytes13, U64, Degree),
        table!("stat_label_count", U32, U64, LabelStatistic),
        table!("stat_reltype_count", U32, U64, ReltypeStatistic),
        table!("self_loop_degree", Bytes12, U64, SelfLoop),
        table!("index_by_definition", Bytes8, Bytes8, IndexDefinition),
        table!("index_catalog", Bytes8, Bytes, IndexCatalog),
        table!("prop_index", VariableBytes, Unit, PropertyIndex),
        table!("index_next_generation", U32, U32, IndexGeneration),
        table!("stat_index_entry_count", Bytes8, U64, IndexEntryStatistic),
        table!(
            "stat_index_distinct_count",
            Bytes8,
            U64,
            IndexDistinctStatistic
        ),
        table!("index_jobs", U32, Bytes, IndexJobs),
    ]
}

pub fn validate_schema(schema: &[TableSpec]) -> Result<(), String> {
    if schema.len() != 24 {
        return Err(format!(
            "production schema must contain 24 tables, observed {}",
            schema.len()
        ));
    }
    let names: BTreeSet<_> = schema.iter().map(|table| table.name.as_str()).collect();
    if names.len() != 24 {
        return Err("production schema table names are not unique".to_string());
    }
    if names.contains("default") {
        return Err("engine default namespace is not a production table".to_string());
    }
    if schema != production_schema() {
        return Err("production schema inventory or order drifted".to_string());
    }
    Ok(())
}
