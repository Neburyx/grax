//! The persisted state of one property-index generation, read whole so that a test can compare it
//! with what its fixture says it must be.

#![allow(dead_code)] // not every test binary using this module needs all of it

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::tables::k_gen;
use grax_storage::{
    order_key, CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState,
    JobKind, JobRecord, JobStatus,
};
use std::ops::Bound;

/// `(order key, node)`, in the order the store holds them.
pub type Pairs = Vec<(Vec<u8>, u64)>;

#[derive(Clone, Copy, Debug)]
pub struct Target {
    pub index: IndexId,
    pub generation: Generation,
    pub label: LabelId,
    pub prop: PropKeyId,
}

#[derive(Debug, PartialEq)]
pub struct State {
    pub row: Option<CatalogRow>,
    pub entries: Pairs,
    pub entry_count: u64,
    pub distinct_count: u64,
}

/// The generation the definition of `(label, prop)` names now.
pub fn target(db: &Database, label: LabelId, prop: PropKeyId) -> Target {
    let read = db.snapshot_read().unwrap();
    let definition = read.index_definition(label.get(), prop.get()).unwrap();
    let (index, generation) = definition.expect("the index is registered");
    Target {
        index,
        generation,
        label,
        prop,
    }
}

pub fn pairs(entries: &[(i64, NodeId)]) -> Pairs {
    let mut pairs: Pairs = entries
        .iter()
        .map(|(value, node)| {
            let key = order_key::encode(&Value::Int(*value)).unwrap();
            (key, node.get())
        })
        .collect();
    pairs.sort();
    pairs
}

pub fn row(state: IndexState, watermark: Option<u64>, job: IndexJobId) -> Option<CatalogRow> {
    Some(CatalogRow {
        state,
        error: None,
        watermark,
        job_id: Some(job),
    })
}

pub fn state(db: &Database, of: Target) -> State {
    let (index, generation) = (of.index.get(), of.generation.get());
    let prefix = k_gen(index, generation);
    let rows = db.store_rows_for_test().unwrap();
    let (_, entries) = rows.iter().find(|(name, _)| *name == "prop_index").unwrap();
    let entries = entries
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(key, _)| {
            let (order, node) = key[prefix.len()..].split_at(key.len() - prefix.len() - 8);
            (order.to_vec(), u64::from_be_bytes(node.try_into().unwrap()))
        })
        .collect();
    let read = db.snapshot_read().unwrap();
    State {
        row: read.index_catalog(index, generation).unwrap(),
        entries,
        entry_count: read.index_entry_count(index, generation).unwrap(),
        distinct_count: read.index_distinct_count(index, generation).unwrap(),
    }
}

/// How many total rows are stored for the generation, which a count of zero does not tell.
pub fn statistic_rows(db: &Database, of: Target) -> usize {
    rows_of(
        db,
        of,
        &["stat_index_entry_count", "stat_index_distinct_count"],
    )
}

/// How many count rows the generation's indexed values have.
pub fn value_rows(db: &Database, of: Target) -> usize {
    rows_of(db, of, &["stat_index_value_count"])
}

fn rows_of(db: &Database, of: Target, families: &[&str]) -> usize {
    let prefix = k_gen(of.index.get(), of.generation.get());
    let rows = db.store_rows_for_test().unwrap();
    rows.iter()
        .filter(|(name, _)| families.contains(name))
        .flat_map(|(_, rows)| rows)
        .filter(|(key, _)| key.starts_with(&prefix))
        .count()
}

pub fn job(db: &Database, id: IndexJobId) -> Option<JobRecord> {
    db.snapshot_read().unwrap().index_job(id.get()).unwrap()
}

pub fn record(
    of: Target,
    kind: JobKind,
    status: JobStatus,
    progress: Option<u64>,
) -> Option<JobRecord> {
    Some(JobRecord {
        kind,
        index_id: of.index,
        generation: of.generation,
        label: of.label,
        prop: of.prop,
        status,
        error: None,
        progress,
    })
}

/// Every node a seek over the whole index returns, sorted, or `None` when the index is not offered.
pub fn offered(db: &Database, of: Target) -> Option<Vec<u64>> {
    let key = IndexKey {
        label: of.label,
        prop: of.prop,
    };
    let all = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    let view = db.snapshot_read().unwrap();
    let found = prop_seek(&view, key, &all, None).unwrap()?;
    let mut found: Vec<u64> = found.map(|node| node.unwrap().get()).collect();
    found.sort_unstable();
    Some(found)
}
