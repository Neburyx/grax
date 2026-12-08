//! Scans over a transaction's own pending state (V2 division F1). J-6 keeps `local_read` out of
//! `src/`, so these cases live here; they read the live-cursor counter, hence the feature gate.

#![cfg(feature = "control-test")]

use grax_core::{LabelId, MemoryGovernor, NodeId, PropMap};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::cursor_liveness::live_cursors;
use grax_traverse::{AllNodesScan, Caps, ExecCtx, Frame, LabelScan, NoProfile, OpId, Operator};

#[test]
fn all_nodes_scan_over_a_local_read_sees_pending_changes() {
    let target = TemporaryDatabaseTarget::reserve("scan-local").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let committed: Vec<NodeId> = (0..3)
        .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("create"))
        .collect();

    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let w = db.begin_write().expect("begin write");
    let created = w
        .create_node(Vec::new(), PropMap::new())
        .expect("pending create");
    w.delete_node(committed[1]).expect("pending delete");

    let mut frame = Frame::new(1, 0);
    {
        let local = w.local_read();
        let mut scan = AllNodesScan::new(OpId(0), &local, 0);
        let mut seen = Vec::new();
        while scan.next(&mut frame, &ctx).expect("pull") {
            assert_eq!(live_cursors(), 1, "counted while live");
            seen.push(frame.node_at(0).expect("a node row"));
        }
        assert_eq!(seen, [committed[0], committed[2], created]);
        assert_eq!(live_cursors(), 0, "released at the end");
    }

    // Nothing from the scan is live when the next mutation is staged.
    assert_eq!(live_cursors(), 0);
    let later = w
        .create_node(Vec::new(), PropMap::new())
        .expect("second pending create");
    let local = w.local_read();
    let mut scan = AllNodesScan::new(OpId(0), &local, 0);
    let mut seen = Vec::new();
    while scan.next(&mut frame, &ctx).expect("pull") {
        seen.push(frame.node_at(0).expect("a node row"));
    }
    assert_eq!(seen, [committed[0], committed[2], created, later]);
}

#[test]
fn label_scan_over_a_local_read_sees_pending_label_changes() {
    let target = TemporaryDatabaseTarget::reserve("label-local").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let l1 = LabelId(1);
    let a = db.create_node(vec![l1], PropMap::new()).expect("create");
    let b = db.create_node(vec![l1], PropMap::new()).expect("create");
    let c = db.create_node(Vec::new(), PropMap::new()).expect("create");

    let w = db.begin_write().expect("begin write");
    w.add_label(c, l1).expect("pending label add");
    w.remove_label(a, l1).expect("pending label removal");
    let d = w
        .create_node(vec![l1], PropMap::new())
        .expect("pending create");

    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let local = w.local_read();
    let mut scan = LabelScan::new(OpId(0), &local, l1, 0);
    let mut frame = Frame::new(1, 0);
    let mut seen = Vec::new();
    while scan.next(&mut frame, &ctx).expect("pull") {
        assert_eq!(live_cursors(), 1, "counted while live");
        seen.push(frame.node_at(0).expect("a node row"));
    }
    assert_eq!(seen, [b, c, d]);
    assert_eq!(live_cursors(), 0, "released at the end");
}
