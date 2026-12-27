//! The test-only call that skips edge ids, through the adapter of the build. The call is the same
//! on both builds, so both take this file.

use grax_core::{EdgeId, NodeId, PropMap};

use super::{settings::Requested, tests::Scratch};
use crate::arm;

#[test]
fn edge_ids_skipped_in_a_write_and_in_an_ingest_batch_stay_skipped_after_reopen() {
    let scratch = Scratch::new("skip");
    let store = scratch.0.join("store");
    let settings = Requested::defaults(16 << 20);
    let database = arm::create(&store, &settings).unwrap();
    let write = database.begin_write().unwrap();
    let ty = write.intern_reltype("KNOWS").unwrap();
    let node = write.create_node(vec![], PropMap::new()).unwrap();
    write.skip_edge_ids_to(2).unwrap();
    let plain = write.create_edge(node, node, ty, PropMap::new()).unwrap();
    let ingested = write
        .ingest(|batch| {
            batch.skip_edge_ids_to(5)?;
            let edge = batch.create_edge(node, node, ty, PropMap::new())?;
            batch.skip_edge_ids_to(8)?;
            Ok(edge)
        })
        .unwrap();
    // The two builds refuse with different variants and the same words.
    let back = write.skip_edge_ids_to(7).unwrap_err().to_string();
    assert!(
        back.contains("the next edge id only moves forward"),
        "{back}"
    );
    write.commit().unwrap();
    drop(database);

    let database = arm::open(&store, &settings).unwrap();
    let write = database.begin_write().unwrap();
    let after = write
        .create_edge(NodeId(0), NodeId(0), ty, PropMap::new())
        .unwrap();
    write.commit().unwrap();
    let edges = database.edge_count().unwrap();
    assert_eq!(
        (plain, ingested, after, edges),
        (EdgeId(2), EdgeId(5), EdgeId(8), 3)
    );
}
