use crate::operations::{
    ActiveTable, Direction, LogicalKey, LogicalMutation, LogicalValue, MetaKey,
};
use crate::record::{encode_edge_record, materialize_edge_record, PayloadKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "representation", content = "value", rename_all = "snake_case")]
pub enum CanonicalKey {
    Utf8(String),
    TypedU64(u64),
    TypedU32(u32),
    Tuple(Vec<u8>),
}

impl CanonicalKey {
    pub fn logical_width(&self) -> Result<u64, String> {
        match self {
            Self::Utf8(value) => u64::try_from(value.len())
                .map_err(|_| "UTF-8 key length does not fit u64".to_string()),
            Self::TypedU64(_) => Ok(8),
            Self::TypedU32(_) => Ok(4),
            Self::Tuple(value) => u64::try_from(value.len())
                .map_err(|_| "tuple key length does not fit u64".to_string()),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MutationBytes {
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub canonical_mutation_bytes: u64,
    pub payload_bytes: u64,
}

pub fn canonical_key(mutation: &LogicalMutation) -> Result<CanonicalKey, String> {
    validate_table_key(mutation)?;
    match &mutation.key {
        LogicalKey::Meta { key } => Ok(CanonicalKey::Utf8(
            match key {
                MetaKey::NextEdge => "next_edge_id",
                MetaKey::EdgeCount => "stat_edge_count",
                MetaKey::CommitSeq => "commit_seq",
            }
            .to_string(),
        )),
        LogicalKey::Edge { edge } => Ok(CanonicalKey::TypedU64(*edge)),
        LogicalKey::Adjacency {
            node,
            reltype,
            edge,
        } => Ok(CanonicalKey::Tuple(k_out(*node, *reltype, *edge).to_vec())),
        LogicalKey::EndpointPair {
            src,
            dst,
            reltype,
            edge,
        } => Ok(CanonicalKey::Tuple(
            k_pair(*src, *dst, *reltype, *edge).to_vec(),
        )),
        LogicalKey::Degree {
            node,
            direction,
            reltype,
        } => Ok(CanonicalKey::Tuple(
            k_degree(*node, direction_tag(*direction), *reltype).to_vec(),
        )),
        LogicalKey::Reltype { reltype } => Ok(CanonicalKey::TypedU32(*reltype)),
        LogicalKey::SelfLoop { node, reltype } => {
            Ok(CanonicalKey::Tuple(k_node_ty(*node, *reltype).to_vec()))
        }
    }
}

pub fn mutation_bytes(
    mutation: &LogicalMutation,
    payload: PayloadKind,
) -> Result<MutationBytes, String> {
    validate_operand(mutation)?;
    let key_bytes = canonical_key(mutation)?.logical_width()?;
    let (value_bytes, payload_bytes) = match &mutation.value {
        LogicalValue::AllocateEdge { .. } | LogicalValue::CounterDelta { .. } => (8, 0),
        LogicalValue::EdgeRecord { edge } => {
            let bytes = encode_edge_record(&materialize_edge_record(*edge, payload))?;
            let len = u64::try_from(bytes.len())
                .map_err(|_| "encoded record length does not fit u64".to_string())?;
            (len, len)
        }
        LogicalValue::Node { .. } => (8, 0),
        LogicalValue::Unit => (0, 0),
    };
    let canonical_mutation_bytes = key_bytes
        .checked_add(value_bytes)
        .ok_or_else(|| "canonical mutation byte count overflowed".to_string())?;
    Ok(MutationBytes {
        key_bytes,
        value_bytes,
        canonical_mutation_bytes,
        payload_bytes,
    })
}

fn validate_table_key(mutation: &LogicalMutation) -> Result<(), String> {
    let matches = matches!(
        (&mutation.table, &mutation.key),
        (ActiveTable::Meta, LogicalKey::Meta { .. })
            | (ActiveTable::Edges, LogicalKey::Edge { .. })
            | (
                ActiveTable::OutAdj | ActiveTable::InAdj,
                LogicalKey::Adjacency { .. }
            )
            | (ActiveTable::OutPair, LogicalKey::EndpointPair { .. })
            | (ActiveTable::Degree, LogicalKey::Degree { .. })
            | (ActiveTable::StatReltypeCount, LogicalKey::Reltype { .. })
            | (ActiveTable::SelfLoopDegree, LogicalKey::SelfLoop { .. })
    );
    if !matches {
        return Err("logical key shape does not match its table".to_string());
    }
    Ok(())
}

fn validate_operand(mutation: &LogicalMutation) -> Result<(), String> {
    validate_table_key(mutation)?;
    let matches = matches!(
        (&mutation.table, &mutation.key, &mutation.value),
        (
            ActiveTable::Meta,
            LogicalKey::Meta {
                key: MetaKey::NextEdge
            },
            LogicalValue::AllocateEdge { delta: 1, .. }
        ) | (
            ActiveTable::Meta,
            LogicalKey::Meta {
                key: MetaKey::EdgeCount | MetaKey::CommitSeq
            },
            LogicalValue::CounterDelta { delta: 1 }
        ) | (
            ActiveTable::Edges,
            LogicalKey::Edge { .. },
            LogicalValue::EdgeRecord { .. }
        ) | (
            ActiveTable::OutAdj | ActiveTable::InAdj,
            LogicalKey::Adjacency { .. },
            LogicalValue::Node { .. }
        ) | (
            ActiveTable::OutPair,
            LogicalKey::EndpointPair { .. },
            LogicalValue::Unit
        ) | (
            ActiveTable::Degree | ActiveTable::StatReltypeCount | ActiveTable::SelfLoopDegree,
            _,
            LogicalValue::CounterDelta { delta: 1.. }
        )
    );
    if !matches {
        return Err("logical mutation value does not match its table/key semantics".to_string());
    }
    Ok(())
}

pub fn verify_codecs() -> Result<(), String> {
    let edge = crate::generator::EdgeInput {
        edge_id: 0x0d0e_0f10_1112_1314,
        src: 0x0102_0304_0506_0708,
        dst: 0x1516_1718_191a_1b1c,
        reltype: 0x090a_0b0c,
        property_seed: 0x2122_2324_2526_2728,
        self_loop: false,
    };
    let checks = [
        (
            PayloadKind::ImdbThreeProperty,
            "25bf9d94beb791a3d13577b0d6c6413a3561da709fe4d3237e9c25a6a29acc53",
        ),
        (
            PayloadKind::GraxbenchOneProperty,
            "ae0acd87db05ed2ec70820cbbcabe0f9beb7bb8712e4b3f161365e428891abdd",
        ),
    ];

    let tuple_checks: [(&str, Vec<u8>, &[u8]); 4] = [
        (
            "out adjacency",
            k_out(edge.src, edge.reltype, edge.edge_id).to_vec(),
            &[
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
            ],
        ),
        (
            "endpoint pair",
            k_pair(edge.src, edge.dst, edge.reltype, edge.edge_id).to_vec(),
            &[
                1, 2, 3, 4, 5, 6, 7, 8, 21, 22, 23, 24, 25, 26, 27, 28, 9, 10, 11, 12, 13, 14, 15,
                16, 17, 18, 19, 20,
            ],
        ),
        (
            "degree",
            k_degree(edge.src, 1, edge.reltype).to_vec(),
            &[1, 2, 3, 4, 5, 6, 7, 8, 1, 9, 10, 11, 12],
        ),
        (
            "self-loop degree",
            k_node_ty(edge.src, edge.reltype).to_vec(),
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
        ),
    ];
    for (name, observed, expected) in tuple_checks {
        if observed != expected {
            return Err(format!("{name} tuple codec drifted"));
        }
    }

    for (payload, expected) in checks {
        let bytes = encode_edge_record(&materialize_edge_record(edge, payload))?;
        let observed = hex(Sha256::digest(bytes).as_slice());
        if observed != expected {
            return Err(format!(
                "{} record codec drifted: expected {expected}, observed {observed}",
                payload.manifest_name()
            ));
        }
    }
    Ok(())
}

#[inline]
pub fn k_out(src: u64, ty: u32, edge: u64) -> [u8; 20] {
    let mut k = [0u8; 20];
    k[0..8].copy_from_slice(&src.to_be_bytes());
    k[8..12].copy_from_slice(&ty.to_be_bytes());
    k[12..20].copy_from_slice(&edge.to_be_bytes());
    k
}

#[inline]
pub fn k_pair(a: u64, b: u64, ty: u32, edge: u64) -> [u8; 28] {
    let mut k = [0u8; 28];
    k[0..8].copy_from_slice(&a.to_be_bytes());
    k[8..16].copy_from_slice(&b.to_be_bytes());
    k[16..20].copy_from_slice(&ty.to_be_bytes());
    k[20..28].copy_from_slice(&edge.to_be_bytes());
    k
}

#[inline]
pub fn k_degree(node: u64, dir: u8, ty: u32) -> [u8; 13] {
    let mut k = [0u8; 13];
    k[0..8].copy_from_slice(&node.to_be_bytes());
    k[8] = dir;
    k[9..13].copy_from_slice(&ty.to_be_bytes());
    k
}

#[inline]
pub fn k_node_ty(node: u64, ty: u32) -> [u8; 12] {
    let mut k = [0u8; 12];
    k[0..8].copy_from_slice(&node.to_be_bytes());
    k[8..12].copy_from_slice(&ty.to_be_bytes());
    k
}

fn direction_tag(direction: Direction) -> u8 {
    match direction {
        Direction::Outgoing => 0,
        Direction::Incoming => 1,
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
