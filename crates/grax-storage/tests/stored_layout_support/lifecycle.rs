//! The catalog, job, definition and generation rows through every index state.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    CatalogRow, Generation, IndexId, IndexState, JobKind, JobRecord, JobStatus, SegmentOutcome,
};

use super::closure::LIFECYCLE_SCRIPT;
use super::expected::*;
use super::index_rows::*;
use super::Store;

fn register(store: &mut Store, label: u32, job_id: u32) {
    let made = store
        .db()
        .create_index(LabelId(label), PropKeyId(PROPKEY))
        .unwrap();
    assert_eq!(made.get(), job_id);
}

fn drop_index(store: &mut Store, label: u32, job_id: u32) {
    let made = store
        .db()
        .drop_index(LabelId(label), PropKeyId(PROPKEY))
        .unwrap();
    assert_eq!(made.get(), job_id);
}

fn segment(store: &Store, job_id: u32, size: u64, outcome: SegmentOutcome) {
    let job_id = grax_storage::IndexJobId(job_id);
    let found = store.db().run_index_job_segment(job_id, size).unwrap();
    assert_eq!(found, outcome);
}

/// Creates a node and expects its record, its label row and the label's count.
fn create(store: &mut Store, id: u64, label: u32, value: Option<Value>, record: &str, count: u64) {
    let props: BTreeMap<_, _> = value.map(|v| (PropKeyId(PROPKEY), v)).into_iter().collect();
    let made = store.db().create_node(vec![LabelId(label)], props).unwrap();
    assert_eq!(made, NodeId(id));
    store.rows.add_all(&[
        row("nodes", id.to_be_bytes(), hex(record)),
        label_row(label, id),
    ]);
    store
        .rows
        .count("stat_label_count", &label.to_be_bytes(), count);
    store
        .rows
        .commit(&[("next_node_id", 1), ("stat_node_count", 1)]);
}

/// Requires that the catalog and job rows the script compared with the store hold every state,
/// kind and status and both sides of every optional field. A new variant or field stops this from
/// compiling. For a new variant, raise the total below as well, so that a script must store it.
fn require_every_index_case(store: &Store) {
    let mut found = BTreeSet::new();
    let option = |name: &str, set: bool| format!("{name} {}", if set { "set" } else { "unset" });
    for value in store.compared("index_catalog") {
        let CatalogRow {
            state,
            error,
            watermark,
            job_id,
        } = postcard::from_bytes(value).expect("a stored catalog row");
        let state = match state {
            IndexState::Building => "building",
            IndexState::Online => "online",
            IndexState::Failed => "failed",
            IndexState::Dropping => "dropping",
        };
        found.insert(format!("state {state}"));
        found.insert(option("catalog error", error.is_some()));
        found.insert(option("catalog watermark", watermark.is_some()));
        found.insert(option("catalog job", job_id.is_some()));
    }
    for value in store.compared("index_jobs") {
        let JobRecord {
            kind,
            index_id: _,
            generation: _,
            label: _,
            prop: _,
            status,
            error,
            progress,
        } = postcard::from_bytes(value).expect("a stored job row");
        let kind = match kind {
            JobKind::Create => "create",
            JobKind::Drop => "drop",
        };
        let status = match status {
            JobStatus::Building => "building",
            JobStatus::Online => "online",
            JobStatus::Failed => "failed",
            JobStatus::Cancelled => "cancelled",
            JobStatus::Dropping => "dropping",
            JobStatus::Removed => "removed",
        };
        found.insert(format!("kind {kind}"));
        found.insert(format!("status {status}"));
        found.insert(option("job error", error.is_some()));
        found.insert(option("job progress", progress.is_some()));
    }
    // Four states, two kinds, six statuses and both sides of five options.
    assert_eq!(found.len(), 4 + 2 + 6 + 2 * 5, "{found:?}");
}

#[test]
fn each_index_lifecycle_step_stores_the_recorded_catalog_and_job_rows() {
    use SegmentOutcome::{Completed, Progressed};

    let mut store = Store::seeded();
    store.plant(next_generation(INDEX, GENERATION));
    store.check("generation planted");

    let [l1, l2, l3, l4, l5] = [LABEL, LABEL + 1, LABEL + 2, LABEL + 3, LABEL + 4];
    let [i0, i1, i2, i3, i4] = [INDEX, INDEX + 1, INDEX + 2, INDEX + 3, INDEX + 4];
    let j = |n: u32| JOB + n;
    let registered = [("next_index_id", 1), ("next_index_job_id", 1)];
    let dropped = [("next_index_job_id", 1)];
    let g = GENERATION;

    let nodes = [
        (l1, Some(Value::Int(1)), NODE_INDEXED_INT, 1),
        (l1, None, NODE_FIRST_LABEL, 2),
        (l1, Some(Value::Bool(true)), NODE_INDEXED_BOOL, 3),
        (l2, Some(Value::Bytes(vec![1])), NODE_BYTES_SECOND_LABEL, 1),
    ];
    for (offset, (label, value, record, count)) in (0..).zip(nodes) {
        create(&mut store, NODE + offset, label, value, record, count);
        store.check("node created");
    }

    register(&mut store, l1, j(0));
    store.rows.add_all(&[
        definition(l1, i0, g),
        catalog(i0, g, CATALOG_REGISTERED),
        job(j(0), JOB_REGISTERED),
    ]);
    store.rows.alter_all(&[next_generation(i0, g + 1)]);
    store.rows.commit(&registered);
    store.check("registered");

    segment(&store, j(0), 1, Progressed);
    store.rows.add_all(&[entry(i0, g, ORDER_ONE, NODE)]);
    statistics(&mut store.rows, i0, g, 1, 1);
    value_count(&mut store.rows, i0, g, ORDER_ONE, 1);
    store.rows.alter_all(&[
        catalog(i0, g, CATALOG_BACKFILLED_ONE),
        job(j(0), JOB_BACKFILLED_ONE),
    ]);
    store.rows.commit(&[]);
    store.check("backfilled one node");

    segment(&store, j(0), 10, Completed);
    store.rows.add_all(&[entry(i0, g, ORDER_TRUE, NODE + 2)]);
    statistics(&mut store.rows, i0, g, 2, 2);
    value_count(&mut store.rows, i0, g, ORDER_TRUE, 1);
    store
        .rows
        .alter_all(&[catalog(i0, g, CATALOG_ONLINE), job(j(0), JOB_ONLINE)]);
    store.rows.commit(&[]);
    store.check("online");

    drop_index(&mut store, l1, j(1));
    store.rows.remove_all(&[definition(l1, i0, g)]);
    store.rows.alter_all(&[catalog(i0, g, CATALOG_DROPPING)]);
    store.rows.add_all(&[job(j(1), JOB_DROPPING)]);
    store.rows.commit(&dropped);
    store.check("dropped");

    // Cleanup takes entries in key order: the boolean sorts before the number.
    segment(&store, j(1), 1, Progressed);
    store.rows.remove_all(&[entry(i0, g, ORDER_TRUE, NODE + 2)]);
    statistics(&mut store.rows, i0, g, 1, 1);
    value_count(&mut store.rows, i0, g, ORDER_TRUE, 0);
    store.rows.alter_all(&[
        catalog(i0, g, CATALOG_CLEANED_ONE),
        job(j(1), JOB_CLEANED_ONE),
    ]);
    store.rows.commit(&[]);
    store.check("cleaned one entry");

    segment(&store, j(1), 10, Completed);
    store.rows.remove_all(&[
        entry(i0, g, ORDER_ONE, NODE),
        catalog(i0, g, CATALOG_CLEANED_ONE),
    ]);
    statistics(&mut store.rows, i0, g, 0, 0);
    value_count(&mut store.rows, i0, g, ORDER_ONE, 0);
    store.rows.alter_all(&[job(j(1), JOB_REMOVED_TWO)]);
    store.rows.commit(&[]);
    store.check("cleanup finished");

    register(&mut store, l2, j(2));
    store.rows.add_all(&[
        definition(l2, i1, 0),
        next_generation(i1, 1),
        catalog(i1, 0, CATALOG_SECOND_REGISTERED),
        job(j(2), JOB_SECOND_REGISTERED),
    ]);
    store.rows.commit(&registered);
    store.check("registered on the second label");

    segment(&store, j(2), 10, Completed);
    store.rows.alter_all(&[
        catalog(i1, 0, CATALOG_BACKFILL_FAILED),
        job(j(2), JOB_BACKFILL_FAILED),
    ]);
    store.rows.commit(&[]);
    store.check("backfill failed");

    register(&mut store, l2, j(4));
    store
        .rows
        .alter_all(&[definition(l2, i2, 0), catalog(i1, 0, CATALOG_REPLACED)]);
    store.rows.add_all(&[
        next_generation(i2, 1),
        catalog(i2, 0, CATALOG_THIRD_REGISTERED),
        job(j(3), JOB_REPLACED_CLEANUP),
        job(j(4), JOB_THIRD_REGISTERED),
    ]);
    store
        .rows
        .commit(&[("next_index_id", 1), ("next_index_job_id", 2)]);
    store.check("registered over the failed one");

    segment(&store, j(4), 10, Completed);
    store.rows.alter_all(&[
        catalog(i2, 0, CATALOG_FAILED_AGAIN),
        job(j(4), JOB_FAILED_AGAIN),
    ]);
    store.rows.commit(&[]);
    store.check("failed again");

    drop_index(&mut store, l2, j(5));
    store.rows.remove_all(&[definition(l2, i2, 0)]);
    store
        .rows
        .alter_all(&[catalog(i2, 0, CATALOG_DROPPING_FAILED)]);
    store.rows.add_all(&[job(j(5), JOB_DROPPING_FAILED)]);
    store.rows.commit(&dropped);
    store.check("failed index dropped");

    for (job_id, index, value, removed) in [
        (j(3), i1, CATALOG_REPLACED, JOB_REPLACED_REMOVED),
        (j(5), i2, CATALOG_DROPPING_FAILED, JOB_FAILED_REMOVED),
    ] {
        segment(&store, job_id, 10, Completed);
        store.rows.remove_all(&[catalog(index, 0, value)]);
        store.rows.alter_all(&[job(job_id, removed)]);
        store.rows.commit(&[]);
        store.check("empty generation cleaned");
    }

    register(&mut store, l3, j(6));
    store.rows.add_all(&[
        definition(l3, i3, 0),
        next_generation(i3, 1),
        catalog(i3, 0, CATALOG_FOURTH_REGISTERED),
        job(j(6), JOB_FOURTH_REGISTERED),
    ]);
    store.rows.commit(&registered);
    store.check("registered on the third label");

    let unindexable = Some(Value::Bytes(vec![2]));
    create(
        &mut store,
        NODE + 4,
        l3,
        unindexable,
        NODE_BYTES_THIRD_LABEL,
        1,
    );
    store.rows.alter_all(&[
        catalog(i3, 0, CATALOG_MUTATION_FAILED),
        job(j(6), JOB_MUTATION_FAILED),
    ]);
    store.check("a mutation failed the building index");

    register(&mut store, l4, j(7));
    store.rows.add_all(&[
        definition(l4, i4, 0),
        next_generation(i4, 1),
        catalog(i4, 0, CATALOG_FIFTH_REGISTERED),
        job(j(7), JOB_FIFTH_REGISTERED),
    ]);
    store.rows.commit(&registered);
    store.check("registered on the fourth label");

    drop_index(&mut store, l4, j(8));
    store.rows.remove_all(&[definition(l4, i4, 0)]);
    store.rows.alter_all(&[
        catalog(i4, 0, CATALOG_DROPPING_WHILE_BUILDING),
        job(j(7), JOB_CANCELLED),
    ]);
    store
        .rows
        .add_all(&[job(j(8), JOB_DROPPING_WHILE_BUILDING)]);
    store.rows.commit(&dropped);
    store.check("dropped while building");

    segment(&store, j(8), 10, Completed);
    store
        .rows
        .remove_all(&[catalog(i4, 0, CATALOG_DROPPING_WHILE_BUILDING)]);
    store.rows.alter_all(&[job(j(8), JOB_BUILDING_REMOVED)]);
    store.rows.commit(&[]);
    store.check("cancelled build cleaned");

    // The raw setters: a second generation of the first index, online with no job.
    let txn = store.db().begin_write().unwrap();
    let generation = txn.next_generation(IndexId(i0)).unwrap();
    assert_eq!(generation, Generation(g + 1));
    txn.set_index_definition(LabelId(l5), PropKeyId(PROPKEY), IndexId(i0), generation)
        .unwrap();
    let online = CatalogRow {
        state: IndexState::Online,
        error: None,
        watermark: None,
        job_id: None,
    };
    txn.set_index_catalog(IndexId(i0), generation, &online)
        .unwrap();
    txn.commit().unwrap();
    store.rows.add_all(&[
        definition(l5, i0, g + 1),
        catalog(i0, g + 1, CATALOG_SET_ONLINE),
    ]);
    store.rows.alter_all(&[next_generation(i0, g + 2)]);
    store.rows.commit(&[]);
    store.check("second generation set");

    store.wrote(&LIFECYCLE_SCRIPT);
    require_every_index_case(&store);
}
