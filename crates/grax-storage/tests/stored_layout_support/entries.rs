//! Property-index entries, both statistics and the value counts, through backfill, node writes and cleanup.

use std::collections::BTreeMap;

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{IndexJobId, SegmentOutcome};

use super::closure::ENTRY_SCRIPT;
use super::expected::*;
use super::index_rows::*;
use super::Store;

const P: PropKeyId = PropKeyId(PROPKEY);
const L: LabelId = LabelId(LABEL);

/// Creates a labelled node with one indexed value and expects its record and label rows.
fn create(store: &mut Store, id: u64, value: Value, record: &str, labelled: u64) {
    let made = store
        .db()
        .create_node(vec![L], BTreeMap::from([(P, value)]))
        .unwrap();
    assert_eq!(made, NodeId(id));
    store.rows.add_all(&[
        row("nodes", id.to_be_bytes(), hex(record)),
        label_row(LABEL, id),
    ]);
    count_labelled(store, labelled);
    store
        .rows
        .commit(&[("next_node_id", 1), ("stat_node_count", 1)]);
}

fn count_labelled(store: &mut Store, count: u64) {
    store
        .rows
        .count("stat_label_count", &LABEL.to_be_bytes(), count);
}

/// The record of `node` changed by one commit.
fn rewrite(store: &mut Store, node: u64, record: &str) {
    store.rows.alter("nodes", &node.to_be_bytes(), &hex(record));
    store.rows.commit(&[]);
}

fn segment(store: &Store, job_id: u32) {
    let found = store
        .db()
        .run_index_job_segment(IndexJobId(job_id), 10)
        .unwrap();
    assert_eq!(found, SegmentOutcome::Completed);
}

#[test]
fn index_entries_and_statistics_follow_backfill_mutation_and_cleanup() {
    let mut store = Store::seeded();
    store.plant(next_generation(INDEX, GENERATION));
    store.check("generation planted");

    let [first, second, third] = [NODE, NODE + 1, NODE + 2];
    let (i, g) = (INDEX, GENERATION);
    let one = |node| entry(i, g, ORDER_ONE, node);
    let truth = |node| entry(i, g, ORDER_TRUE, node);
    let text = entry(i, g, ORDER_A_NUL, third);

    for (node, count) in [(first, 1), (second, 2)] {
        create(&mut store, node, Value::Int(1), NODE_INDEXED_INT, count);
        store.check("node created");
    }

    assert_eq!(store.db().create_index(L, P).unwrap().get(), JOB);
    store.rows.add_all(&[
        definition(LABEL, i, g),
        catalog(i, g, CATALOG_REGISTERED),
        job(JOB, JOB_REGISTERED),
    ]);
    store.rows.alter_all(&[next_generation(i, g + 1)]);
    store
        .rows
        .commit(&[("next_index_id", 1), ("next_index_job_id", 1)]);
    store.check("registered");

    segment(&store, JOB);
    store.rows.add_all(&[one(first), one(second)]);
    statistics(&mut store.rows, i, g, 2, 1);
    value_count(&mut store.rows, i, g, ORDER_ONE, 2);
    store.rows.alter_all(&[
        catalog(i, g, CATALOG_ONLINE_PAIR),
        job(JOB, JOB_ONLINE_PAIR),
    ]);
    store.rows.commit(&[]);
    store.check("backfilled a shared value");

    let value = Value::Str("a\0".into());
    create(&mut store, third, value, NODE_INDEXED_STR, 3);
    store.rows.add_all(std::slice::from_ref(&text));
    statistics(&mut store.rows, i, g, 3, 2);
    value_count(&mut store.rows, i, g, ORDER_A_NUL, 1);
    store.check("inserted by a new node");

    store
        .db()
        .set_node_prop(NodeId(first), P, Value::Bool(true))
        .unwrap();
    store.rows.remove_all(&[one(first)]);
    store.rows.add_all(&[truth(first)]);
    statistics(&mut store.rows, i, g, 3, 3);
    value_count(&mut store.rows, i, g, ORDER_ONE, 1);
    value_count(&mut store.rows, i, g, ORDER_TRUE, 1);
    rewrite(&mut store, first, NODE_INDEXED_BOOL);
    store.check("value changed");

    store.db().remove_node_prop(NodeId(second), P).unwrap();
    store.rows.remove_all(&[one(second)]);
    statistics(&mut store.rows, i, g, 2, 2);
    value_count(&mut store.rows, i, g, ORDER_ONE, 0);
    rewrite(&mut store, second, NODE_FIRST_LABEL);
    store.check("value removed");

    store.db().delete_node(NodeId(third)).unwrap();
    store.rows.remove_all(&[
        text,
        row("nodes", third.to_be_bytes(), []),
        label_row(LABEL, third),
    ]);
    statistics(&mut store.rows, i, g, 1, 1);
    value_count(&mut store.rows, i, g, ORDER_A_NUL, 0);
    count_labelled(&mut store, 2);
    store.rows.commit(&[("stat_node_count", -1)]);
    store.check("node deleted");

    store.db().remove_label(NodeId(first), L).unwrap();
    store
        .rows
        .remove_all(&[truth(first), label_row(LABEL, first)]);
    statistics(&mut store.rows, i, g, 0, 0);
    value_count(&mut store.rows, i, g, ORDER_TRUE, 0);
    count_labelled(&mut store, 1);
    rewrite(&mut store, first, NODE_UNLABELLED_BOOL);
    store.check("label removed");

    store.db().add_label(NodeId(first), L).unwrap();
    store.rows.add_all(&[truth(first), label_row(LABEL, first)]);
    statistics(&mut store.rows, i, g, 1, 1);
    value_count(&mut store.rows, i, g, ORDER_TRUE, 1);
    count_labelled(&mut store, 2);
    rewrite(&mut store, first, NODE_INDEXED_BOOL);
    store.check("label added back");

    let cleanup = store.db().drop_index(L, P).unwrap().get();
    assert_eq!(cleanup, JOB + 1);
    store.rows.remove_all(&[definition(LABEL, i, g)]);
    store.rows.alter_all(&[catalog(i, g, CATALOG_DROPPING)]);
    store.rows.add_all(&[job(cleanup, JOB_DROPPING)]);
    store.rows.commit(&[("next_index_job_id", 1)]);
    store.check("dropped");

    segment(&store, cleanup);
    store
        .rows
        .remove_all(&[truth(first), catalog(i, g, CATALOG_DROPPING)]);
    statistics(&mut store.rows, i, g, 0, 0);
    value_count(&mut store.rows, i, g, ORDER_TRUE, 0);
    store.rows.alter_all(&[job(cleanup, JOB_REMOVED_ONE)]);
    store.rows.commit(&[]);
    store.check("cleanup finished");

    store.wrote(&ENTRY_SCRIPT);
}
