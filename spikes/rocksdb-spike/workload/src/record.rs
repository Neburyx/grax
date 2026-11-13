use crate::generator::EdgeInput;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct NodeId(pub u64);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct RelTypeId(pub u32);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct PropKeyId(pub u32);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct LabelId(pub u32);

// Variant order and shapes mirror grax_core::Value and are part of the postcard contract.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum StoredValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<StoredValue>),
    Map(BTreeMap<String, StoredValue>),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct EdgeRecord {
    pub src: NodeId,
    pub dst: NodeId,
    pub ty: RelTypeId,
    pub props: BTreeMap<PropKeyId, StoredValue>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct NodeRecord {
    pub labels: Vec<LabelId>,
    pub props: BTreeMap<PropKeyId, StoredValue>,
}

pub fn minimal_node_record() -> NodeRecord {
    NodeRecord {
        labels: Vec::new(),
        props: BTreeMap::new(),
    }
}

pub fn encode_node_record(record: &NodeRecord) -> Result<Vec<u8>, String> {
    postcard::to_stdvec(record).map_err(|error| format!("node record encoding failed: {error}"))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadKind {
    ImdbThreeProperty,
    GraxbenchOneProperty,
}

impl PayloadKind {
    pub fn manifest_name(self) -> &'static str {
        match self {
            Self::ImdbThreeProperty => "imdb_three_property",
            Self::GraxbenchOneProperty => "graxbench_one_property",
        }
    }

    pub fn from_manifest_name(name: &str) -> Result<Self, String> {
        match name {
            "imdb_three_property" => Ok(Self::ImdbThreeProperty),
            "graxbench_one_property" => Ok(Self::GraxbenchOneProperty),
            other => Err(format!("unknown payload arm {other}")),
        }
    }
}

pub fn materialize_edge_record(edge: EdgeInput, payload: PayloadKind) -> EdgeRecord {
    let props = match payload {
        PayloadKind::ImdbThreeProperty => BTreeMap::from([
            (
                PropKeyId(0),
                StoredValue::Str(IMDB_CATEGORIES[(edge.property_seed % 8) as usize].to_string()),
            ),
            (
                PropKeyId(1),
                StoredValue::Int(((edge.property_seed >> 8) % 10) as i64),
            ),
            (
                PropKeyId(2),
                StoredValue::Str(format!(
                    "[\"character-{}\"]",
                    (edge.property_seed >> 16) % 100_000
                )),
            ),
        ]),
        PayloadKind::GraxbenchOneProperty => BTreeMap::from([(
            PropKeyId(0),
            StoredValue::Int(1 + (edge.property_seed % 100) as i64),
        )]),
    };
    EdgeRecord {
        src: NodeId(edge.src),
        dst: NodeId(edge.dst),
        ty: RelTypeId(edge.reltype),
        props: strip_nulls(props),
    }
}

pub fn encode_edge_record(record: &EdgeRecord) -> Result<Vec<u8>, String> {
    postcard::to_stdvec(record).map_err(|error| format!("edge record encoding failed: {error}"))
}

pub fn strip_nulls(props: BTreeMap<PropKeyId, StoredValue>) -> BTreeMap<PropKeyId, StoredValue> {
    props
        .into_iter()
        .filter(|(_, value)| !matches!(value, StoredValue::Null))
        .collect()
}

const IMDB_CATEGORIES: [&str; 8] = [
    "actor",
    "actress",
    "director",
    "writer",
    "producer",
    "composer",
    "cinematographer",
    "editor",
];
