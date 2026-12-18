//! A bulk delete staged in a write transaction is seen by every ordered scan of that same
//! transaction before it commits, a snapshot opened earlier keeps the old rows, and the committed
//! rows are the ones the family set defines.

mod commit_matrix;

use std::ops::Bound::Unbounded;

use commit_matrix::{
    assert_inventory, diff,
    sets::{stage, SETS},
};
use grax_core::LabelId;
use grax_storage::{Database, LocalRead, SnapshotRead, TopologyReadProduct, TraversalScanProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// `(edge, other end, type)`
type Hop = (u64, u64, u32);

/// Everything the ordered scans and counters show, for nodes 0 to 7 and label 1.
#[derive(Debug, PartialEq)]
struct View {
    nodes: Vec<u64>,
    label: Vec<u64>,
    indexed: Vec<u64>,
    /// `(node, out edges, in edges)` as `(edge, other end, type)`, for every node 0 to 7.
    adjacency: Vec<(u64, Vec<Hop>, Vec<Hop>)>,
    pairs: Vec<Vec<(u64, u32)>>,
    counts: (u64, u64, u64),
}

fn view<R: TraversalScanProduct + TopologyReadProduct>(read: &R, counts: (u64, u64, u64)) -> View {
    fn rows<T, E: std::fmt::Debug>(cursor: impl Iterator<Item = Result<T, E>>) -> Vec<T> {
        cursor.map(|item| item.unwrap()).collect()
    }
    View {
        nodes: rows(read.all_nodes_cursor(None).unwrap()),
        label: rows(read.label_cursor(1, None).unwrap()),
        indexed: rows(read.prop_index_cursor(Unbounded, Unbounded, None).unwrap()),
        adjacency: (0..8)
            .map(|node| {
                let out = rows(read.out_cursor(node, None, None).unwrap());
                (node, out, rows(read.in_cursor(node, None, None).unwrap()))
            })
            .collect(),
        pairs: [(0, 1), (2, 3), (6, 7)]
            .map(|(a, b)| read.pair(a, b, None, true).unwrap())
            .to_vec(),
        counts,
    }
}

fn snapshot_view(read: &SnapshotRead) -> View {
    let label = read.label_cardinality(LabelId(1)).unwrap();
    view(
        read,
        (
            read.node_count().unwrap(),
            read.edge_count().unwrap(),
            label,
        ),
    )
}

fn local_view(read: &LocalRead<'_>) -> View {
    let label = read.label_cardinality(LabelId(1)).unwrap();
    view(
        read,
        (
            read.node_count().unwrap(),
            read.edge_count().unwrap(),
            label,
        ),
    )
}

#[test]
fn a_bulk_delete_is_visible_to_every_ordered_scan_in_the_same_transaction() {
    let set = &SETS[3];
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("bulk-delete").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    (set.setup)(db);

    // Written out by hand: eight indexed nodes, edge ids 0, 1 and 2 for 0->1, 2->3 and 6->7.
    let all: Vec<u64> = (0..8).collect();
    let edge = |id, other| vec![(id, other, 5)];
    let before = View {
        nodes: all.clone(),
        label: all.clone(),
        indexed: all,
        adjacency: vec![
            (0, edge(0, 1), vec![]),
            (1, vec![], edge(0, 0)),
            (2, edge(1, 3), vec![]),
            (3, vec![], edge(1, 2)),
            (4, vec![], vec![]),
            (5, vec![], vec![]),
            (6, edge(2, 7), vec![]),
            (7, vec![], edge(2, 6)),
        ],
        pairs: vec![vec![(0, 5)], vec![(1, 5)], vec![(2, 5)]],
        counts: (8, 3, 8),
    };
    let snapshot = db.snapshot_read().unwrap();
    assert_eq!(snapshot_view(&snapshot), before);
    let rows_before = db.store_rows_for_test().unwrap();

    // Six node rows go: four through detach_delete (taking edges 0 and 1 with them), two plain.
    let txn = stage(db, &set.mutation);
    let survivors = View {
        nodes: vec![6, 7],
        label: vec![6, 7],
        indexed: vec![6, 7],
        adjacency: (0..8)
            .map(|node| match node {
                6 => (6, edge(2, 7), vec![]),
                7 => (7, vec![], edge(2, 6)),
                _ => (node, vec![], vec![]),
            })
            .collect(),
        pairs: vec![vec![], vec![], vec![(2, 5)]],
        counts: (2, 1, 2),
    };
    let seen = local_view(&txn.local_read());
    assert_eq!(seen, survivors);
    let earlier = snapshot_view(&snapshot);
    assert_eq!(earlier, before, "an earlier snapshot is private");
    assert_eq!(earlier.counts.0 - seen.counts.0, 6);
    assert_eq!(earlier.counts.1 - seen.counts.1, 2);

    // That the commit never issues a range delete is the adapter's own commit-path guard.
    txn.commit().unwrap();
    let after = db.store_rows_for_test().unwrap();
    assert_inventory(&after);
    assert_eq!(diff(&rows_before, &after), (set.expected)());
    assert_eq!(snapshot_view(&db.snapshot_read().unwrap()), survivors);
    drop(snapshot);
    owned.close().unwrap();
}
