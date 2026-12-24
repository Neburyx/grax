//! The family sets: a setup, one change staged in a write transaction, and the exact
//! rows that change must add, remove or alter, computed from the key helpers and the codecs and
//! never read back from the store. Each set counts its own setup commits as a literal.

use super::{be4, be8, Change};
use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::tables::{k_degree, k_gen, k_index_def, k_label, k_out, k_pair, k_prop_index};
use grax_storage::{
    order_key, Database, EdgeRecord, IndexReadProduct, IndexState, NodeRecord, SegmentOutcome,
    StorageError, WriteTxn,
};
use grax_storage::{CatalogRow, Generation, IndexId, IndexJobId, JobKind, JobRecord, JobStatus};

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
    /// Runs and commits itself; the second function stages the same change in a live transaction.
    AutoCommit(
        fn(&Database) -> Result<u64, StorageError>,
        for<'a> fn(&'a Database) -> WriteTxn<'a>,
    ),
}

/// Runs a mutation to its commit and returns the commit sequence or the typed error.
pub fn apply(db: &Database, mutation: &Mutation) -> Result<u64, StorageError> {
    match mutation {
        Mutation::Staged(stage) => commit(stage(db)),
        Mutation::AutoCommit(run, _) => run(db),
    }
}

/// Stages a set's change in a live transaction and leaves it uncommitted.
pub fn stage<'a>(db: &'a Database, mutation: &Mutation) -> WriteTxn<'a> {
    match mutation {
        Mutation::Staged(stage) | Mutation::AutoCommit(_, stage) => stage(db),
    }
}

/// Commits a staged transaction and hands back the typed error, so a failure test can inspect it.
pub fn commit(txn: WriteTxn<'_>) -> Result<u64, StorageError> {
    txn.commit()
}

pub const SETS: [Set; 4] = [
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
    Set {
        name: "index registration",
        setup_commits: 1,
        setup: registration_setup,
        mutation: Mutation::AutoCommit(register_index, stage_registration),
        expected: registration_expected,
    },
    Set {
        name: "bulk delete",
        setup_commits: 3,
        setup: delete_setup,
        mutation: Mutation::Staged(stage_deletes),
        expected: delete_expected,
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
        .alter("meta", b"stat_edges_created", &be8(0), &be8(1))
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

/// The key of the count row of the indexed value `value`.
fn value_row(value: i64) -> Vec<u8> {
    let order = order_key::encode(&Value::Int(value)).unwrap();
    [&k_gen(INDEX.0, INDEX.1)[..], &order].concat()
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
        .add("stat_index_value_count", &value_row(8), &be8(1))
        .sorted()
}

/// Interns one label and one property key, so the dictionary counters are not at zero.
fn registration_setup(db: &Database) {
    let txn = db.begin_write().unwrap();
    assert_eq!(txn.intern_label("Seed").unwrap(), LabelId(0));
    assert_eq!(txn.intern_propkey("seed").unwrap(), PropKeyId(0));
    txn.commit().unwrap();
}

/// Registers an index on new names in one auto-committing call.
fn register_index(db: &Database) -> Result<u64, StorageError> {
    let registration = db.create_index_named("Person", "age")?;
    let record = registration.record;
    assert_eq!(registration.job_id, IndexJobId(0));
    assert_eq!(record.kind, JobKind::Create);
    assert_eq!(
        (record.index_id, record.generation),
        (IndexId(0), Generation(0))
    );
    assert_eq!((record.label, record.prop), (LabelId(1), PropKeyId(1)));
    assert_eq!(record.status, JobStatus::Building);
    assert_eq!((record.error, record.progress), (None, None));
    db.commit_seq()
}

fn stage_registration(db: &Database) -> WriteTxn<'_> {
    let txn = db.begin_write().unwrap();
    txn.create_index_named_for_test("Person", "age").unwrap();
    txn
}

fn registration_expected() -> Change {
    let job = postcard::to_stdvec(&JobRecord {
        kind: JobKind::Create,
        index_id: IndexId(0),
        generation: Generation(0),
        label: LabelId(1),
        prop: PropKeyId(1),
        status: JobStatus::Building,
        error: None,
        progress: None,
    })
    .unwrap();
    let catalog = postcard::to_stdvec(&CatalogRow {
        state: IndexState::Building,
        error: None,
        watermark: None,
        job_id: Some(IndexJobId(0)),
    })
    .unwrap();
    Change::default()
        .alter("meta", b"commit_seq", &be8(1), &be8(2))
        .alter("meta", b"next_label_id", &be8(1), &be8(2))
        .alter("meta", b"next_propkey_id", &be8(1), &be8(2))
        .alter("meta", b"next_index_id", &be8(0), &be8(1))
        .alter("meta", b"next_index_job_id", &be8(0), &be8(1))
        .add("label_fwd", b"Person", &be4(1))
        .add("label_rev", &be4(1), b"Person")
        .add("propkey_fwd", b"age", &be4(1))
        .add("propkey_rev", &be4(1), b"age")
        .add("index_next_generation", &be4(0), &be4(1))
        .add("index_by_definition", &k_index_def(1, 1), &k_gen(0, 0))
        .add("index_catalog", &k_gen(0, 0), &catalog)
        .add("index_jobs", &be4(0), &job)
        .sorted()
}

/// An empty store gets the index and builds it in one segment; then eight indexed nodes
/// (property value equal to the node id) and edges 0 -> 1, 2 -> 3 and 6 -> 7 of type 5 are
/// written in one transaction.
fn delete_setup(db: &Database) {
    let job = db.create_index(LABEL, PROP).unwrap();
    assert_eq!(
        db.run_index_job_segment(job, 10).unwrap(),
        SegmentOutcome::Completed
    );
    let txn = db.begin_write().unwrap();
    for id in 0..8 {
        assert_eq!(
            txn.create_node(vec![LABEL], props(id)).unwrap(),
            NodeId(id as u64)
        );
    }
    for (src, dst) in [(0, 1), (2, 3), (6, 7)] {
        txn.create_edge(NodeId(src), NodeId(dst), TYPE, PropMap::new())
            .unwrap();
    }
    txn.commit().unwrap();
    let view = db.snapshot_read().unwrap();
    let (id, generation) = view.index_definition(1, 1).unwrap().unwrap();
    assert_eq!((id.get(), generation.get()), INDEX);
    let row = view.index_catalog(INDEX.0, INDEX.1).unwrap().unwrap();
    assert_eq!(row.state, IndexState::Online);
    assert_eq!(db.node_count().unwrap(), 8);
    assert_eq!(db.edge_count().unwrap(), 3);
}

/// Nodes 0 to 3 have edges and go through `detach_delete`; nodes 4 and 5 have none and go
/// through `delete_node`. Nodes 6 and 7 and their edge stay.
fn stage_deletes(db: &Database) -> WriteTxn<'_> {
    let txn = db.begin_write().unwrap();
    for id in 0..4 {
        txn.detach_delete(NodeId(id)).unwrap();
    }
    for id in 4..6 {
        txn.delete_node(NodeId(id)).unwrap();
    }
    txn
}

fn delete_expected() -> Change {
    let edge = |src, dst| {
        postcard::to_stdvec(&EdgeRecord {
            src: NodeId(src),
            dst: NodeId(dst),
            ty: TYPE,
            props: PropMap::new(),
        })
        .unwrap()
    };
    let counter = k_gen(INDEX.0, INDEX.1);
    let mut change = Change::default()
        .alter("meta", b"commit_seq", &be8(3), &be8(4))
        .alter("meta", b"stat_node_count", &be8(8), &be8(2))
        .alter("meta", b"stat_edge_count", &be8(3), &be8(1))
        .alter("stat_label_count", &be4(1), &be8(8), &be8(2))
        .alter("stat_index_entry_count", &counter, &be8(8), &be8(2))
        .alter("stat_index_distinct_count", &counter, &be8(8), &be8(2))
        .alter("stat_reltype_count", &be4(5), &be8(3), &be8(1))
        .remove("edges", &be8(0), &edge(0, 1))
        .remove("edges", &be8(1), &edge(2, 3));
    for id in 0..6u64 {
        let entry = k_prop_index(
            INDEX.0,
            INDEX.1,
            &order_key::encode(&Value::Int(id as i64)).unwrap(),
            id,
        );
        change = change
            .remove("nodes", &be8(id), &record(id as i64))
            .remove("label_index", &k_label(1, id), &[])
            .remove("prop_index", &entry, &[])
            .remove("stat_index_value_count", &value_row(id as i64), &be8(1));
    }
    for (edge_id, src, dst) in [(0u64, 0u64, 1u64), (1, 2, 3)] {
        change = change
            .remove("out_adj", &k_out(src, 5, edge_id), &be8(dst))
            .remove("in_adj", &k_out(dst, 5, edge_id), &be8(src))
            .remove("out_pair", &k_pair(src, dst, 5, edge_id), &[])
            .remove("degree", &k_degree(src, 0, 5), &be8(1))
            .remove("degree", &k_degree(dst, 1, 5), &be8(1));
    }
    change.sorted()
}
