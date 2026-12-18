//! A write transaction that is dropped or rolled back leaves no trace: for each family set the
//! staged change is first observed in the transaction, and after the drop or rollback every row
//! of every family equals the rows taken before it was staged and the next transaction observes
//! exactly the state the setup left (scans, adjacency, records, dictionary, index definition and
//! index job).

mod commit_matrix;

use commit_matrix::{
    assert_inventory,
    sets::{stage, SETS},
};
use grax_core::{DatabaseId, EdgeId, LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    Database, DictKind, IndexReadProduct, IndexState, JobKind, JobStatus, LocalRead,
    TopologyReadProduct, TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::ops::Bound::Unbounded;

/// `(edge, other end, type)`
type Hops = Vec<(u64, u64, u32)>;

/// Everything the next transaction can observe about the graph, the dictionary and the index.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    nodes: Vec<u64>,
    label: Vec<u64>,
    indexed: Vec<u64>,
    out: Vec<(u64, Hops)>,
    incoming: Vec<(u64, Hops)>,
    /// Node, edge and label-1 counts.
    counts: (u64, u64, u64),
    /// `(node, its property value)` for the nodes that exist among 0 to 7.
    records: Vec<(u64, i64)>,
    /// `(edge, source, destination)` for the edges that exist among 0 to 2.
    edges: Vec<(u64, u64, u64)>,
    labels: Vec<(u32, String)>,
    keys: Vec<(u32, String)>,
    /// The ids the names `Person` (label) and `age` (property key) resolve to.
    forward: (Option<u32>, Option<u32>),
    definition: bool,
    catalog: Option<IndexState>,
    job: Option<(JobKind, JobStatus)>,
}

fn rows<T, E: std::fmt::Debug>(cursor: impl Iterator<Item = Result<T, E>>) -> Vec<T> {
    cursor.map(|item| item.unwrap()).collect()
}

fn observe(read: &LocalRead<'_>, db: DatabaseId) -> Seen {
    let per_node = |hops: &dyn Fn(u64) -> Hops| -> Vec<(u64, Hops)> {
        (0..8)
            .map(|node| (node, hops(node)))
            .filter(|(_, hops)| !hops.is_empty())
            .collect()
    };
    let records = (0..8)
        .filter_map(|id| read.node(NodeId(id), db).unwrap().map(|node| (id, node)))
        .map(|(id, node)| {
            assert_eq!(node.labels, [LabelId(1)]);
            match node.props.get(&PropKeyId(1)) {
                Some(Value::Int(value)) => (id, *value),
                other => panic!("node {id} property: {other:?}"),
            }
        })
        .collect();
    let edges = (0..3)
        .filter_map(|id| read.edge(EdgeId(id), db).unwrap().map(|edge| (id, edge)))
        .map(|(id, edge)| {
            assert_eq!(edge.ty.get(), 5);
            (id, edge.src.get(), edge.dst.get())
        })
        .collect();
    let names = |kind| {
        (0..3)
            .filter_map(|id| read.dict_name_raw(kind, id).unwrap().map(|name| (id, name)))
            .collect::<Vec<_>>()
    };
    Seen {
        nodes: rows(read.all_nodes_cursor(None).unwrap()),
        label: rows(read.label_cursor(1, None).unwrap()),
        indexed: rows(read.prop_index_cursor(Unbounded, Unbounded, None).unwrap()),
        out: per_node(&|node| rows(read.out_cursor(node, None, None).unwrap())),
        incoming: per_node(&|node| rows(read.in_cursor(node, None, None).unwrap())),
        counts: (
            read.node_count().unwrap(),
            read.edge_count().unwrap(),
            read.label_cardinality(LabelId(1)).unwrap(),
        ),
        records,
        edges,
        labels: names(DictKind::Label),
        keys: names(DictKind::PropKey),
        forward: (
            read.dict_id_raw(DictKind::Label, "Person").unwrap(),
            read.dict_id_raw(DictKind::PropKey, "age").unwrap(),
        ),
        definition: read.index_definition(1, 1).unwrap().is_some(),
        catalog: read.index_catalog(0, 0).unwrap().map(|row| row.state),
        job: read.index_job(0).unwrap().map(|job| (job.kind, job.status)),
    }
}

/// The expected observation of nodes with these property values and edges of type 5, every node
/// carrying label 1, built from the lists alone.
fn graph(records: &[(u64, i64)], indexed: bool, edges: &[(u64, u64, u64)]) -> Seen {
    let nodes: Vec<u64> = records.iter().map(|&(id, _)| id).collect();
    let hops = |end: fn(&(u64, u64, u64)) -> (u64, u64)| {
        (0..8)
            .map(|node| {
                let hops: Hops = edges
                    .iter()
                    .filter(|edge| end(edge).0 == node)
                    .map(|edge| (edge.0, end(edge).1, 5))
                    .collect();
                (node, hops)
            })
            .filter(|(_, hops)| !hops.is_empty())
            .collect()
    };
    Seen {
        label: nodes.clone(),
        indexed: if indexed { nodes.clone() } else { vec![] },
        out: hops(|&(_, src, dst)| (src, dst)),
        incoming: hops(|&(_, src, dst)| (dst, src)),
        counts: (nodes.len() as u64, edges.len() as u64, nodes.len() as u64),
        records: records.to_vec(),
        edges: edges.to_vec(),
        nodes,
        ..Seen::default()
    }
}

/// An index on label 1 property 1 that was built to completion.
fn built(seen: Seen) -> Seen {
    Seen {
        definition: true,
        catalog: Some(IndexState::Online),
        job: Some((JobKind::Create, JobStatus::Online)),
        ..seen
    }
}

fn names(label: &[(u32, &str)], key: &[(u32, &str)]) -> Seen {
    let own = |pairs: &[(u32, &str)]| pairs.iter().map(|&(id, n)| (id, n.to_owned())).collect();
    Seen {
        labels: own(label),
        keys: own(key),
        ..Seen::default()
    }
}

/// What the setup of each set leaves, which a discarded write must restore.
fn settled(set: usize) -> Seen {
    match set {
        0 => graph(&[(0, 7)], false, &[]),
        1 => built(graph(&[(0, 7)], true, &[])),
        2 => names(&[(0, "Seed")], &[(0, "seed")]),
        _ => {
            let eight: Vec<_> = (0..8).map(|id| (id, id as i64)).collect();
            built(graph(&eight, true, &[(0, 0, 1), (1, 2, 3), (2, 6, 7)]))
        }
    }
}

/// What the transaction itself observes once the change is staged.
fn staged(set: usize) -> Seen {
    match set {
        0 => graph(&[(0, 7), (1, 8)], false, &[(0, 0, 1)]),
        1 => built(graph(&[(0, 7), (1, 8)], true, &[(0, 0, 1)])),
        2 => Seen {
            forward: (Some(1), Some(1)),
            definition: true,
            catalog: Some(IndexState::Building),
            job: Some((JobKind::Create, JobStatus::Building)),
            ..names(&[(0, "Seed"), (1, "Person")], &[(0, "seed"), (1, "age")])
        },
        _ => built(graph(&[(6, 6), (7, 7)], true, &[(2, 6, 7)])),
    }
}

fn leaves_nothing(set: usize, rolled_back: bool) {
    let under_test = &SETS[set];
    let what = format!(
        "{} ({})",
        under_test.name,
        if rolled_back { "rollback" } else { "drop" }
    );
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("rollback-visibility").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    (under_test.setup)(db);
    let id = db.database_id();
    let baseline = db.store_rows_for_test().unwrap();
    assert_inventory(&baseline);
    {
        let check = db.begin_write().unwrap();
        assert_eq!(
            observe(&check.local_read(), id),
            settled(set),
            "{what}: setup"
        );
    }

    let pending = stage(db, &under_test.mutation);
    assert_eq!(
        observe(&pending.local_read(), id),
        staged(set),
        "{what}: staged"
    );
    if rolled_back {
        pending.rollback();
    } else {
        drop(pending);
    }

    assert_eq!(
        db.store_rows_for_test().unwrap(),
        baseline,
        "{what}: every row"
    );
    assert_eq!(
        db.commit_seq().unwrap(),
        under_test.setup_commits,
        "{what}: commit count"
    );
    let next = db.begin_write().unwrap();
    assert_eq!(
        observe(&next.local_read(), id),
        settled(set),
        "{what}: next transaction"
    );
    next.rollback();
    owned.close().unwrap();
}

#[test]
fn a_dropped_or_rolled_back_write_restores_every_persisted_row_for_the_next_transaction() {
    for set in 0..SETS.len() {
        leaves_nothing(set, false);
        leaves_nothing(set, true);
    }
}
