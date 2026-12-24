#![forbid(unsafe_code)]
//! Writes the frozen workload's transactions through the public product API.
//!
//! One frozen transaction is one product transaction. The server regime creates each edge by itself
//! and the ingest regime creates them in one bulk ingest. What was committed is read back from the
//! store, not taken from the input.

use grax_core::{NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{Database, StorageError};
use rocksdb_spike_workload::{
    materialize_edge_record, EdgeInput, PayloadKind, Regime, StoredValue, Transaction,
};

/// Nodes created by each bootstrap commit, far below the default write limits.
pub const NODES_PER_COMMIT: u64 = 10_000;

/// One commit as the store shows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Commit {
    /// How far the commit moved the store's edge count.
    pub edges: u64,
    /// The sequence the commit returned.
    pub sequence: u64,
}

/// Why a write stopped.
#[derive(Debug)]
pub enum Fault {
    /// The store answered with something the workload does not expect: a verdict on the product.
    Differs(String),
    /// An operation failed, which says nothing about what the store holds.
    Failed(String),
}

impl From<StorageError> for Fault {
    fn from(error: StorageError) -> Self {
        Self::Failed(error.to_string())
    }
}

/// Create `count` empty nodes on an empty store, check their ids run from 0, and return the commit
/// sequence they leave.
pub fn bootstrap_nodes(db: &Database, count: u64) -> Result<u64, Fault> {
    let mut next = 0;
    while next < count {
        let end = count.min(next + NODES_PER_COMMIT);
        let txn = db.begin_write()?;
        for expected in next..end {
            let id = txn.create_node(Vec::new(), PropMap::new())?;
            if id.0 != expected {
                return Err(Fault::Differs(format!("node {expected} was given id {id}")));
            }
        }
        txn.commit()?;
        next = end;
    }
    Ok(db.commit_seq()?)
}

/// Commit each transaction in order. Relationship types and property keys go in as raw ids, so the
/// dictionary stays empty.
pub fn write_transactions(
    db: &Database,
    transactions: &[Transaction],
    payload: PayloadKind,
) -> Result<Vec<Commit>, Fault> {
    let mut commits = Vec::with_capacity(transactions.len());
    for transaction in transactions {
        let writes = transaction
            .edges
            .iter()
            .map(|&edge| edge_write(edge, payload))
            .collect::<Result<Vec<_>, _>>()
            .map_err(Fault::Failed)?;
        let before = db.edge_count()?;
        let txn = db.begin_write()?;
        let ids = match transaction.regime {
            Regime::Server => writes
                .into_iter()
                .map(|(src, dst, ty, props)| txn.create_edge(src, dst, ty, props))
                .collect::<Result<Vec<_>, StorageError>>(),
            Regime::Ingest => txn.ingest(|batch| {
                writes
                    .into_iter()
                    .map(|(src, dst, ty, props)| batch.create_edge(src, dst, ty, props))
                    .collect::<Result<Vec<_>, StorageError>>()
            }),
        }?;
        for (id, edge) in ids.iter().zip(&transaction.edges) {
            if id.0 != edge.edge_id {
                let found = format!("edge {} was given id {id}", edge.edge_id);
                return Err(Fault::Differs(found));
            }
        }
        let sequence = txn.commit()?;
        let after = db.edge_count()?;
        let edges = after.checked_sub(before).ok_or_else(|| {
            Fault::Differs(format!("the edge count fell from {before} to {after}"))
        })?;
        commits.push(Commit { edges, sequence });
    }
    Ok(commits)
}

fn edge_write(
    edge: EdgeInput,
    payload: PayloadKind,
) -> Result<(NodeId, NodeId, RelTypeId, PropMap), String> {
    let record = materialize_edge_record(edge, payload);
    let props = record
        .props
        .into_iter()
        .map(|(key, value)| Ok((PropKeyId(key.0), product_value(value)?)))
        .collect::<Result<PropMap, String>>()?;
    Ok((
        NodeId(record.src.0),
        NodeId(record.dst.0),
        RelTypeId(record.ty.0),
        props,
    ))
}

/// The product value of a payload value. The workload's payloads hold strings and integers only.
pub fn product_value(value: StoredValue) -> Result<Value, String> {
    match value {
        StoredValue::Str(value) => Ok(Value::Str(value)),
        StoredValue::Int(value) => Ok(Value::Int(value)),
        other => Err(format!("{other:?} is not a payload value")),
    }
}
