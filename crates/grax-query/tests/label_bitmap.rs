//! Many label tests are answered from the label's index, so a node that is only tested is not read.
//! The answers must be those of a write transaction, which reads every record.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, PropMap, ResultCell, Value};
use grax_query::{execute, parse_statement, prepare_statement, Caps};
use grax_storage::{Database, QueryReadProduct, RefCatalog, TopologyReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

/// The rows of `src` and the node records it asked the engine for.
fn run<R>(db: &Database, read: R, node_reads: fn(&R) -> u64, src: &str) -> (Vec<String>, u64)
where
    R: QueryReadProduct + TopologyReadProduct,
{
    let parsed = parse_statement(src).unwrap();
    let topology = StoreProductTopology::new(read);
    let prepared = prepare_statement(&parsed, topology.read()).unwrap();
    let catalog = RefCatalog::new(topology.read());
    let governor = MemoryGovernor::new(1 << 24);
    let before = node_reads(topology.read());
    let result = execute(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &governor,
        Caps::default(),
    )
    .unwrap();
    let mut rows: Vec<String> = result
        .rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(value) => format!("{value:?}"),
            other => panic!("{src}: {other:?}"),
        })
        .collect();
    rows.sort();
    (rows, node_reads(topology.read()) - before)
}

/// 500 `:A` nodes, each with one relationship to a node of its own, nine in ten of those `:B`.
fn graph() -> (OwnedTemporaryDatabase<Database>, TemporaryCleanupAuthority) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("bitmap-rows").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let write = owned.handle().begin_write().unwrap();
    let a = write.intern_label("A").unwrap();
    let b = write.intern_label("B").unwrap();
    let r = write.intern_reltype("R").unwrap();
    let u = write.intern_propkey("u").unwrap();
    // More `:B` than `:A`, so that the statements start at `:A` and test `:B` at the far end.
    for _ in 0..200 {
        write.create_node(vec![b], PropMap::new()).unwrap();
    }
    for i in 0..500 {
        let labels = if i % 10 == 0 { vec![] } else { vec![b] };
        let props = PropMap::from([(u, Value::Int(i))]);
        let to = write.create_node(labels, props).unwrap();
        let from = write.create_node(vec![a], PropMap::new()).unwrap();
        write.create_edge(from, to, r, PropMap::new()).unwrap();
    }
    write.commit().unwrap();
    (owned, authority)
}

#[test]
fn a_label_tested_often_is_answered_without_the_records() {
    let (owned, _authority) = graph();
    let db = owned.handle();
    for src in [
        "MATCH (x:A)-[:R]->(y:B) RETURN count(*)",
        "MATCH (x:A)-[:R]->(y) WHERE y:B RETURN count(*)",
        // Two checks of one label share its bitmap.
        "MATCH (x:A)-[:R]->(y:B) WHERE y:B RETURN count(*)",
    ] {
        let read = db.snapshot_read().unwrap();
        let (rows, reads) = run(db, read, |r| r.node_reads_for_test(), src);
        assert_eq!(rows, ["Int(450)"], "{src}");
        // The first tests, and the 50 nodes the index does not list.
        assert!(reads <= 130, "{src}: {reads} node records read");
    }
    // A property read of the tested node: fewer tests than the label's count build nothing.
    let read = db.snapshot_read().unwrap();
    let src = "MATCH (x:A)-[:R]->(y:B) WHERE y.u >= 0 RETURN count(*)";
    let (rows, reads) = run(db, read, |r| r.node_reads_for_test(), src);
    assert_eq!((rows, reads), (vec!["Int(450)".to_owned()], 500));
    // A property read after a hit reads the record.
    let read = db.snapshot_read().unwrap();
    let src = "MATCH (x:A)-[:R]->(y:B) RETURN y.u";
    let (rows, reads) = run(db, read, |r| r.node_reads_for_test(), src);
    assert_eq!((rows.len(), reads), (450, 500));
}

#[test]
fn a_write_transaction_reads_its_own_changes_from_the_records() {
    let (owned, _authority) = graph();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let a = write.intern_label("A").unwrap();
    let b = write.intern_label("B").unwrap();
    let r = write.intern_reltype("R").unwrap();
    for _ in 0..3 {
        let to = write.create_node(vec![b], PropMap::new()).unwrap();
        let from = write.create_node(vec![a], PropMap::new()).unwrap();
        write.create_edge(from, to, r, PropMap::new()).unwrap();
    }
    let src = "MATCH (x:A)-[:R]->(y:B) RETURN count(*)";
    let local = write.local_read();
    let (rows, _) = run(db, local, |_| 0, src);
    assert_eq!(rows, ["Int(453)"]);
    write.rollback();
}
