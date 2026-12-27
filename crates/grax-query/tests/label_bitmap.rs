//! Many label tests are answered from the label's index, so a node that is only tested is not read.
//! The answers must be those of a write transaction, which reads every record.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, PropMap, ResultCell};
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
    let rows = result
        .rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(value) => format!("{value:?}"),
            other => panic!("{src}: {other:?}"),
        })
        .collect();
    (rows, node_reads(topology.read()) - before)
}

#[test]
fn a_label_tested_often_is_answered_without_the_records() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("bitmap-rows").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let a = write.intern_label("A").unwrap();
    let b = write.intern_label("B").unwrap();
    let r = write.intern_reltype("R").unwrap();
    for i in 0..500 {
        let labels = if i % 10 == 0 { vec![] } else { vec![b] };
        let to = write.create_node(labels, PropMap::new()).unwrap();
        let from = write.create_node(vec![a], PropMap::new()).unwrap();
        write.create_edge(from, to, r, PropMap::new()).unwrap();
    }
    write.commit().unwrap();

    let src = "MATCH (x:A)-[:R]->(y:B) RETURN count(*)";
    let read = db.snapshot_read().unwrap();
    let (rows, reads) = run(db, read, |r| r.node_reads_for_test(), src);
    let write = db.begin_write().unwrap();
    let local = write.local_read();
    let (all_read, _) = run(db, local, |_| 0, src);
    write.rollback();

    assert_eq!(rows, ["Int(450)"]);
    assert_eq!(rows, all_read);
    // The 64 first tests, and the 50 nodes the index does not list.
    assert!(reads <= 130, "{reads} node records read");
}
