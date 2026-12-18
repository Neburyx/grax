//! The family sets: a setup, one change staged in a write transaction, and the exact
//! rows that change must add, remove or alter, computed from the key helpers and the codecs and
//! never read back from the store. Each set counts its own setup commits as a literal.

use super::{be4, be8, Change};
use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::tables::{k_degree, k_gen, k_label, k_out, k_pair, k_prop_index};
use grax_storage::{
    order_key, Database, EdgeRecord, IndexReadProduct, IndexState, NodeRecord, SegmentOutcome,
    StorageError, WriteTxn,
};

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);
const TYPE: RelTypeId = RelTypeId(5);

/// A set: a setup that builds the baseline, a staged mutation held in a live write transaction,
/// and the exact rows the committed mutation must add, remove or alter. The expectation takes no
/// database: it is derived from the key helpers and the codecs alone.
pub struct Set {
    pub name: &'static str,
    /// Commits the setup makes, counted here and not read from the store.
    pub setup_commits: u64,
    pub setup: fn(&Database),
    pub mutation: Mutation,
    pub expected: fn() -> Change,
}

/// The mutation a set commits. A staged one leaves its transaction live for the caller to commit,
/// hold or drop; an auto-committing one (a DDL call) commits itself.
pub enum Mutation {
    Staged(for<'a> fn(&'a Database) -> WriteTxn<'a>),
    AutoCommit(fn(&Database) -> Result<u64, StorageError>),
}

/// Runs a mutation to its commit and returns the commit sequence or the typed error.
pub fn apply(db: &Database, mutation: &Mutation) -> Result<u64, StorageError> {
    match mutation {
        Mutation::Staged(stage) => commit(stage(db)),
        Mutation::AutoCommit(run) => run(db),
    }
}

/// Commits a staged transaction and hands back the typed error, so a failure test can inspect it.
pub fn commit(txn: WriteTxn<'_>) -> Result<u64, StorageError> {
    txn.commit()
}

pub const SETS: [Set; 2] = [
    Set {
        name: "graph write",
        setup_commits: 1,
        setup: graph_setup,
        mutation: Mutation::Staged(stage_graph),
        expected: graph_expected,
    },
    Set {
        name: "index-bearing graph write",
        setup_commits: 3,
        setup: index_setup,
        mutation: Mutation::Staged(stage_graph),
        expected: index_expected,
    },
];

fn props(value: i64) -> PropMap {
    PropMap::from([(PROP, Value::Int(value))])
}

fn record(value: i64) -> Vec<u8> {
    postcard::to_stdvec(&NodeRecord {
        labels: vec![LABEL],
        props: props(value),
    })
    .unwrap()
}

/// Node 0 exists after setup.
fn graph_setup(db: &Database) {
    assert_eq!(db.create_node(vec![LABEL], props(7)).unwrap(), NodeId(0));
}

/// Node 1 carrying the indexed property, and an edge 0 -> 1, in one transaction.
fn stage_graph(db: &Database) -> WriteTxn<'_> {
    let txn = db.begin_write().unwrap();
    assert_eq!(txn.create_node(vec![LABEL], props(8)).unwrap(), NodeId(1));
    txn.create_edge(NodeId(0), NodeId(1), TYPE, PropMap::new())
        .unwrap();
    txn
}

/// Rows the mutation changes with or without an index; `seq` is the commit count before it.
fn graph_change(seq: u64) -> Change {
    let edge = postcard::to_stdvec(&EdgeRecord {
        src: NodeId(0),
        dst: NodeId(1),
        ty: TYPE,
        props: PropMap::new(),
    })
    .unwrap();
    Change::default()
        .alter("meta", b"commit_seq", &be8(seq), &be8(seq + 1))
        .alter("meta", b"next_node_id", &be8(1), &be8(2))
        .alter("meta", b"stat_node_count", &be8(1), &be8(2))
        .alter("meta", b"next_edge_id", &be8(0), &be8(1))
        .alter("meta", b"stat_edge_count", &be8(0), &be8(1))
        .add("nodes", &be8(1), &record(8))
        .add("label_index", &k_label(1, 1), &[])
        .alter("stat_label_count", &be4(1), &be8(1), &be8(2))
        .add("edges", &be8(0), &edge)
        .add("out_adj", &k_out(0, 5, 0), &be8(1))
        .add("in_adj", &k_out(1, 5, 0), &be8(0))
        .add("out_pair", &k_pair(0, 1, 5, 0), &[])
        .add("degree", &k_degree(0, 0, 5), &be8(1))
        .add("degree", &k_degree(1, 1, 5), &be8(1))
        .add("stat_reltype_count", &be4(5), &be8(1))
}

fn graph_expected() -> Change {
    graph_change(1).sorted()
}

/// The index is the first ever created, so it is `(0, 0)`: `next_index_id` starts at 0 and the
/// first allocation returns the current value (`ddl_alloc_u32`), and a new index's generation
/// counter starts at 0 (`ddl_alloc_generation`).
const INDEX: (u32, u32) = (0, 0);

/// An index on the written property driven to online, then node 0 carrying an indexed value.
fn index_setup(db: &Database) {
    let job = db.create_index(LABEL, PROP).unwrap();
    assert_eq!(
        db.run_index_job_segment(job, 10).unwrap(),
        SegmentOutcome::Completed
    );
    graph_setup(db);
    let view = db.snapshot_read().unwrap();
    let (id, generation) = view.index_definition(1, 1).unwrap().unwrap();
    assert_eq!((id.get(), generation.get()), INDEX);
    let row = view.index_catalog(INDEX.0, INDEX.1).unwrap().unwrap();
    assert_eq!(row.state, IndexState::Online);
}

fn index_expected() -> Change {
    let entry = k_prop_index(
        INDEX.0,
        INDEX.1,
        &order_key::encode(&Value::Int(8)).unwrap(),
        1,
    );
    let counter = k_gen(INDEX.0, INDEX.1);
    graph_change(3)
        .add("prop_index", &entry, &[])
        .alter("stat_index_entry_count", &counter, &be8(1), &be8(2))
        .alter("stat_index_distinct_count", &counter, &be8(1), &be8(2))
        .sorted()
}
