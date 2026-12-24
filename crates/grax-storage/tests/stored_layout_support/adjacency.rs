//! Adjacency, pair, label-index and counter rows, through creation and removal down to zero.

use std::collections::BTreeMap;

use grax_core::{EdgeId, LabelId, NodeId, RelTypeId};

use super::closure::ADJACENCY_SCRIPT;
use super::expected::*;
use super::Store;

const SECOND_LABEL: u32 = LABEL + 1;
const X: u64 = NODE;
const Y: u64 = NODE + 1;

/// The counts the script's edges leave: X out, X in, Y in, all edges of the type, X's self-loops.
fn counts(store: &mut Store, x_out: u64, x_in: u64, y_in: u64, of_type: u64, loops: u64) {
    let rows = &mut store.rows;
    let mut set = |family: &str, key: Vec<u8>, value: u64| {
        // A count that is zero before and after has no row to remove.
        if value != 0 || rows.0[family].contains_key(&key) {
            rows.count(family, &key, value);
        }
    };
    set("degree", degree_key(X, 0, RELTYPE), x_out);
    set("degree", degree_key(X, 1, RELTYPE), x_in);
    set("degree", degree_key(Y, 1, RELTYPE), y_in);
    set(
        "stat_reltype_count",
        RELTYPE.to_be_bytes().to_vec(),
        of_type,
    );
    set("self_loop_degree", self_loop_key(X, RELTYPE), loops);
}

#[test]
fn adjacency_and_counter_rows_follow_every_edge_and_label_change() {
    let mut store = Store::seeded();
    let ty = RelTypeId(RELTYPE);
    let first = LABEL.to_be_bytes();
    let second = SECOND_LABEL.to_be_bytes();
    let parallel = |edge| adjacency_rows(edge, X, Y, EDGE_PLAIN);
    let looped = |edge| adjacency_rows(edge, X, X, EDGE_LOOP);
    let created_edge = [
        ("next_edge_id", 1),
        ("stat_edge_count", 1),
        ("stat_edges_created", 1),
    ];

    let both = vec![LabelId(LABEL), LabelId(SECOND_LABEL)];
    let made = store.db().create_node(both, BTreeMap::new()).unwrap();
    assert_eq!(made, NodeId(X));
    store.rows.add_all(&[
        row("nodes", X.to_be_bytes(), hex(NODE_BOTH_LABELS)),
        label_row(LABEL, X),
        label_row(SECOND_LABEL, X),
    ]);
    store.rows.count("stat_label_count", &first, 1);
    store.rows.count("stat_label_count", &second, 1);
    store
        .rows
        .commit(&[("next_node_id", 1), ("stat_node_count", 1)]);
    store.check("two-label node");

    let made = store
        .db()
        .create_node(vec![LabelId(LABEL)], BTreeMap::new())
        .unwrap();
    assert_eq!(made, NodeId(Y));
    store.rows.add_all(&[
        row("nodes", Y.to_be_bytes(), hex(NODE_FIRST_LABEL)),
        label_row(LABEL, Y),
    ]);
    store.rows.count("stat_label_count", &first, 2);
    store
        .rows
        .commit(&[("next_node_id", 1), ("stat_node_count", 1)]);
    store.check("one-label node");

    for (offset, x_out, y_in) in [(0, 1, 1), (1, 2, 2)] {
        let made = store
            .db()
            .create_edge(NodeId(X), NodeId(Y), ty, BTreeMap::new())
            .unwrap();
        assert_eq!(made, EdgeId(EDGE + offset));
        store.rows.add_all(&parallel(EDGE + offset));
        counts(&mut store, x_out, 0, y_in, x_out, 0);
        store.rows.commit(&created_edge);
        store.check("parallel edge");
    }

    let made = store
        .db()
        .create_edge(NodeId(X), NodeId(X), ty, BTreeMap::new())
        .unwrap();
    assert_eq!(made, EdgeId(EDGE + 2));
    store.rows.add_all(&looped(EDGE + 2));
    counts(&mut store, 3, 1, 2, 3, 1);
    store.rows.commit(&created_edge);
    store.check("self-loop");

    let txn = store.db().begin_write().unwrap();
    txn.ingest(|batch| {
        let a = batch.create_edge(NodeId(X), NodeId(Y), ty, BTreeMap::new())?;
        let b = batch.create_edge(NodeId(X), NodeId(X), ty, BTreeMap::new())?;
        assert_eq!((a, b), (EdgeId(EDGE + 3), EdgeId(EDGE + 4)));
        Ok(())
    })
    .unwrap();
    txn.commit().unwrap();
    store.rows.add_all(&parallel(EDGE + 3));
    store.rows.add_all(&looped(EDGE + 4));
    counts(&mut store, 5, 2, 3, 5, 2);
    store.rows.commit(&[
        ("next_edge_id", 2),
        ("stat_edge_count", 2),
        ("stat_edges_created", 2),
    ]);
    store.check("bulk ingested edges");

    store.db().delete_edge(EdgeId(EDGE)).unwrap();
    store.rows.remove_all(&parallel(EDGE));
    counts(&mut store, 4, 2, 2, 4, 2);
    store.rows.commit(&[("stat_edge_count", -1)]);
    store.check("parallel edge deleted");

    store.db().delete_edge(EdgeId(EDGE + 2)).unwrap();
    store.rows.remove_all(&looped(EDGE + 2));
    counts(&mut store, 3, 1, 2, 3, 1);
    store.rows.commit(&[("stat_edge_count", -1)]);
    store.check("self-loop deleted");

    store
        .db()
        .remove_label(NodeId(X), LabelId(SECOND_LABEL))
        .unwrap();
    store
        .rows
        .alter("nodes", &X.to_be_bytes(), &hex(NODE_FIRST_LABEL));
    store.rows.remove_all(&[label_row(SECOND_LABEL, X)]);
    store.rows.count("stat_label_count", &second, 0);
    store.rows.commit(&[]);
    store.check("second label removed");

    store.db().detach_delete(NodeId(X)).unwrap();
    store.rows.remove_all(&parallel(EDGE + 1));
    store.rows.remove_all(&parallel(EDGE + 3));
    store.rows.remove_all(&looped(EDGE + 4));
    counts(&mut store, 0, 0, 0, 0, 0);
    store.rows.remove_all(&[
        row("nodes", X.to_be_bytes(), hex(NODE_FIRST_LABEL)),
        label_row(LABEL, X),
    ]);
    store.rows.count("stat_label_count", &first, 1);
    store
        .rows
        .commit(&[("stat_edge_count", -3), ("stat_node_count", -1)]);
    store.check("node detach-deleted");

    store.wrote(&ADJACENCY_SCRIPT);
}
