//! The check behind [`Database::verify_consistency_for_test`](crate::Database): every derived row
//! is recomputed from the node and edge records and compared with what is stored.

use std::collections::{BTreeMap, BTreeSet};

use super::SnapshotLease;
use crate::kv::codec::LogicalValue;
use crate::kv::family::CfId;
use crate::kv::traversal::{OwnedTraversal, SnapshotTraversal, TraversalBounds};
use crate::prop_index::IndexState;
use crate::record::{decode, EdgeRecord, NodeRecord};
use crate::tables::*;
use crate::{order_key, StorageError};

/// The rows of a family: each key with its value, which is empty where a family stores none.
type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

fn corrupt(what: String) -> StorageError {
    StorageError::Corrupt(format!("consistency: {what}"))
}

fn equal(name: &str, stored: u64, expected: u64) -> Result<(), StorageError> {
    if stored == expected {
        Ok(())
    } else {
        Err(corrupt(format!(
            "{name} ({stored}) != expected ({expected})"
        )))
    }
}

/// Calls `visit` with every row of `family`. A key or value that is not of the family's kind is a
/// decode error, not a mismatch.
fn walk(
    lease: &SnapshotLease,
    family: CfId,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let mut cursor = lease.traverse(family, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let descriptor = family.descriptor();
        for (codec, bytes) in [
            (descriptor.key, entry.key()),
            (descriptor.value, entry.value()),
        ] {
            codec
                .decode(bytes)
                .map_err(|error| StorageError::Codec(format!("{family:?}: {error:?}")))?;
        }
        visit(entry.key(), entry.value())?;
    }
    Ok(())
}

fn rows(lease: &SnapshotLease, family: CfId) -> Result<Rows, StorageError> {
    let mut found = Rows::new();
    walk(lease, family, |key, value| {
        found.insert(key.to_vec(), value.to_vec());
        Ok(())
    })?;
    Ok(found)
}

/// Fails on the first row that is missing, holds another value, or has no record behind it.
fn same_rows(family: CfId, stored: &Rows, expected: &Rows) -> Result<(), StorageError> {
    let name = family.descriptor().name;
    for (key, value) in expected {
        match stored.get(key) {
            Some(found) if found == value => {}
            Some(found) => {
                return Err(corrupt(format!(
                    "{name} row {key:?} holds {found:?}, expected {value:?}"
                )))
            }
            None => return Err(corrupt(format!("{name} row {key:?} is missing"))),
        }
    }
    match stored.keys().find(|key| !expected.contains_key(*key)) {
        Some(key) => Err(corrupt(format!("{name} row {key:?} belongs to no record"))),
        None => Ok(()),
    }
}

fn counter_rows(counts: BTreeMap<Vec<u8>, u64>) -> Rows {
    counts
        .into_iter()
        .map(|(key, count)| (key, count.to_be_bytes().to_vec()))
        .collect()
}

fn id(key: &[u8]) -> Result<u64, StorageError> {
    key.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| corrupt(format!("record key {key:?} is not an id")))
}

/// An online or building index, with the entries the node records call for.
struct Indexed {
    /// Online: the stored entries and counts are exactly the expected ones. A building generation
    /// holds only part of them.
    online: bool,
    label: u32,
    prop: u32,
    index_id: u32,
    generation: u32,
    /// Each expected entry key.
    entries: Rows,
    /// The number of expected entries of each value, by the key of its count row.
    values: BTreeMap<Vec<u8>, u64>,
}

fn indexed(lease: &SnapshotLease) -> Result<Vec<Indexed>, StorageError> {
    let mut indexed = Vec::new();
    for (key, value) in rows(lease, CfId::IndexByDefinition)? {
        let key: [u8; 8] = *crate::fixed_key(CfId::IndexByDefinition, &key)?;
        let value: [u8; 8] = *crate::fixed_key(CfId::IndexByDefinition, &value)?;
        // The two halves of either row are a pair of `u32`s, as in a generation's key.
        let ((label, prop), (index_id, generation)) = (split_gen(&key), split_gen(&value));
        let row = crate::read::index_catalog(lease, index_id, generation)?
            .ok_or_else(|| corrupt(format!("index ({label}, {prop}) has no catalog row")))?;
        if matches!(row.state, IndexState::Online | IndexState::Building) {
            indexed.push(Indexed {
                online: row.state == IndexState::Online,
                label,
                prop,
                index_id,
                generation,
                entries: Rows::new(),
                values: BTreeMap::new(),
            });
        }
    }
    Ok(indexed)
}

/// The base-storage cross-table invariants, read through the one lease `lease`.
pub(super) fn consistency_in(lease: &SnapshotLease) -> Result<(), StorageError> {
    let mut indexes = indexed(lease)?;

    let mut nodes = BTreeSet::new();
    let mut label_rows = Rows::new();
    let mut label_counts = BTreeMap::<u32, u64>::new();
    walk(lease, CfId::Nodes, |key, value| {
        let node = id(key)?;
        nodes.insert(node);
        let record: NodeRecord = decode(value)?;
        for label in &record.labels {
            let row = k_label(label.get(), node).to_vec();
            if label_rows.insert(row, Vec::new()).is_some() {
                return Err(corrupt(format!("node {node} holds {label:?} twice")));
            }
            *label_counts.entry(label.get()).or_default() += 1;
        }
        for index in &mut indexes {
            if !record.labels.iter().any(|label| label.get() == index.label) {
                continue;
            }
            let prop = record.props.iter().find(|(key, _)| key.get() == index.prop);
            let Some((_, value)) = prop else {
                continue;
            };
            let value = match order_key::encode(value) {
                Ok(value) => value,
                Err(error) if index.online => {
                    return Err(corrupt(format!(
                        "node {node} is under an online index: {error}"
                    )))
                }
                // The backfill fails the index when it reaches this node.
                Err(_) => continue,
            };
            let (index_id, generation) = (index.index_id, index.generation);
            index
                .entries
                .insert(k_prop_index(index_id, generation, &value, node), Vec::new());
            let count_key = [&k_gen(index_id, generation)[..], &value].concat();
            *index.values.entry(count_key).or_default() += 1;
        }
        Ok(())
    })?;

    let mut edges = 0u64;
    let (mut out_adj, mut in_adj, mut out_pair) = (Rows::new(), Rows::new(), Rows::new());
    let mut degrees = BTreeMap::<Vec<u8>, u64>::new();
    let mut self_loops = BTreeMap::<Vec<u8>, u64>::new();
    let mut reltypes = BTreeMap::<Vec<u8>, u64>::new();
    walk(lease, CfId::Edges, |key, value| {
        let edge = id(key)?;
        edges += 1;
        let record: EdgeRecord = decode(value)?;
        let (src, dst, ty) = (record.src.get(), record.dst.get(), record.ty.get());
        if !nodes.contains(&src) || !nodes.contains(&dst) {
            return Err(corrupt(format!("edge {edge} has a missing endpoint")));
        }
        out_adj.insert(k_out(src, ty, edge).to_vec(), dst.to_be_bytes().to_vec());
        in_adj.insert(k_out(dst, ty, edge).to_vec(), src.to_be_bytes().to_vec());
        out_pair.insert(k_pair(src, dst, ty, edge).to_vec(), Vec::new());
        *degrees.entry(k_degree(src, 0, ty).to_vec()).or_default() += 1;
        *degrees.entry(k_degree(dst, 1, ty).to_vec()).or_default() += 1;
        if src == dst {
            *self_loops.entry(k_node_ty(src, ty).to_vec()).or_default() += 1;
        }
        *reltypes.entry(ty.to_be_bytes().to_vec()).or_default() += 1;
        Ok(())
    })?;

    let stored_nodes = crate::read::meta_u64(lease, M_NODE_COUNT)?;
    let stored_edges = crate::read::meta_u64(lease, M_EDGE_COUNT)?;
    equal("node_count vs NODES.len", stored_nodes, nodes.len() as u64)?;
    equal("edge_count vs EDGES.len", stored_edges, edges)?;

    for (family, expected) in [
        (CfId::OutAdj, out_adj),
        (CfId::InAdj, in_adj),
        (CfId::OutPair, out_pair),
        (CfId::LabelIndex, label_rows),
        (CfId::Degree, counter_rows(degrees)),
        (CfId::SelfLoopDegree, counter_rows(self_loops)),
        (CfId::StatReltypeCount, counter_rows(reltypes)),
    ] {
        same_rows(family, &rows(lease, family)?, &expected)?;
    }

    // This family can be counted and read by key but not walked.
    equal(
        "stat_label_count rows",
        lease.entry_count(CfId::StatLabelCount)?,
        label_counts.len() as u64,
    )?;
    for (label, expected) in label_counts {
        let stored = crate::read::read_u64(lease, CfId::StatLabelCount, LogicalValue::U32(label))?;
        equal(&format!("count of label {label}"), stored, expected)?;
    }

    check_indexes(lease, indexes)
}

/// The entries and counts of each index. A building generation holds part of its entries, so it is
/// only required to hold no other; one being removed or failed is not compared. No entry or count
/// may outlive its generation.
fn check_indexes(lease: &SnapshotLease, indexes: Vec<Indexed>) -> Result<(), StorageError> {
    let entries = rows(lease, CfId::PropIndex)?;
    let value_counts = rows(lease, CfId::StatIndexValueCount)?;
    let catalog = rows(lease, CfId::IndexCatalog)?;
    for (family, stored) in [
        (CfId::PropIndex, &entries),
        (CfId::StatIndexValueCount, &value_counts),
    ] {
        if let Some(key) = stored
            .keys()
            .find(|key| key.get(..8).is_none_or(|gen| !catalog.contains_key(gen)))
        {
            let name = family.descriptor().name;
            return Err(corrupt(format!("{name} row {key:?} has no generation")));
        }
    }
    for key in catalog.keys() {
        let key: [u8; 8] = *crate::fixed_key(CfId::IndexCatalog, key)?;
        let (index_id, generation) = split_gen(&key);
        let row = crate::read::index_catalog(lease, index_id, generation)?;
        let defined = indexes
            .iter()
            .any(|index| (index.index_id, index.generation) == (index_id, generation));
        if row.is_some_and(|row| row.state == IndexState::Online) && !defined {
            return Err(corrupt(format!(
                "generation ({index_id}, {generation}) is online with no definition"
            )));
        }
    }
    check_removed_counts(lease, &catalog)?;
    for index in indexes {
        let generation = k_gen(index.index_id, index.generation);
        let of_generation = |all: &Rows| -> Rows {
            all.iter()
                .filter(|(key, _)| key.starts_with(&generation))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        };
        let (label, prop) = (index.label, index.prop);
        if !index.online {
            if let Some(key) = of_generation(&entries)
                .keys()
                .find(|key| !index.entries.contains_key(*key))
            {
                return Err(corrupt(format!(
                    "prop_index row {key:?} of building index ({label}, {prop}) belongs to no record"
                )));
            }
            continue;
        }
        same_rows(CfId::PropIndex, &of_generation(&entries), &index.entries)?;
        for (family, expected) in [
            (CfId::StatIndexEntryCount, index.entries.len()),
            (CfId::StatIndexDistinctCount, index.values.len()),
        ] {
            let stored = crate::read::index_count(lease, family, index.index_id, index.generation)?;
            let name = family.descriptor().name;
            equal(
                &format!("{name} of index ({label}, {prop})"),
                stored,
                expected as u64,
            )?;
        }
        same_rows(
            CfId::StatIndexValueCount,
            &of_generation(&value_counts),
            &counter_rows(index.values),
        )?;
    }
    Ok(())
}

/// The entry and distinct counts cannot be walked, so they are read for every generation ever
/// allocated that has no catalog row.
fn check_removed_counts(lease: &SnapshotLease, catalog: &Rows) -> Result<(), StorageError> {
    let allocated = crate::read::meta_u64(lease, M_NEXT_INDEX)?;
    for index_id in 0..allocated {
        let index_id = u32::try_from(index_id)
            .map_err(|_| corrupt(format!("index id {index_id} is out of range")))?;
        let next = crate::read::read_u32_optional(
            lease,
            CfId::IndexNextGeneration,
            LogicalValue::U32(index_id),
        )?;
        for generation in 0..next.unwrap_or(0) {
            if catalog.contains_key(k_gen(index_id, generation).as_slice()) {
                continue;
            }
            for family in [CfId::StatIndexEntryCount, CfId::StatIndexDistinctCount] {
                let stored = crate::read::index_count(lease, family, index_id, generation)?;
                let name = family.descriptor().name;
                equal(
                    &format!("{name} of removed generation ({index_id}, {generation})"),
                    stored,
                    0,
                )?;
            }
        }
    }
    Ok(())
}
