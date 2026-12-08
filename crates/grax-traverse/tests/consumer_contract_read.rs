//! The read-pipeline surface (inventory §1b) as `grax-query` builds it.
//!
//! Each shape cites the consumer line it mirrors (`grax-query/src/` unless the path says
//! otherwise). A missing member, bound or signature is a compile error here. Behaviour is proven by
//! each operator's own tests; the assertions here only keep every shape reached from a test.

use grax_core::{MemoryGovernor, NodeId, PropMap};
use grax_storage::{Database, QueryReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    AllNodesScan, Caps, CollectProfile, ExecCtx, Frame, NoProfile, NodesByIds, OpId, Operator,
    ProfileSink,
};

/// `execute.rs:2657`.
type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `execute.rs:2966-2967`: `AllNodesScan::new(id, self.view, slot.0)`, boxed.
fn all_nodes_scan<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    id: OpId,
    slot: usize,
) -> BoxedOp<'t, P> {
    let src: BoxedOp<'t, P> = Box::new(AllNodesScan::new(id, view, slot));
    src
}

/// `execute.rs:3392`: `NodesByIds::new(id, ids, slot)` over collected seek candidates.
fn nodes_by_ids<'t, P: ProfileSink + 't>(
    id: OpId,
    ids: Vec<NodeId>,
    slot: usize,
) -> BoxedOp<'t, P> {
    Box::new(NodesByIds::new(id, ids, slot))
}

/// `execute.rs:2911` and `:3397`: the provably empty seed.
fn empty_nodes_by_ids<'t, P: ProfileSink + 't>(id: OpId) -> BoxedOp<'t, P> {
    Box::new(NodesByIds::new(id, Vec::new(), 0))
}

fn drain<P: ProfileSink>(mut op: BoxedOp<'_, P>, profile: &P) -> Vec<NodeId> {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(profile, &gov, Caps::default());
    let mut frame = Frame::new(1, 0);
    let mut seen = Vec::new();
    while op.next(&mut frame, &ctx).expect("pull") {
        seen.push(frame.node_at(0).expect("a node row"));
    }
    seen
}

#[test]
fn read_scan_shapes_compile_and_run() {
    let target = TemporaryDatabaseTarget::reserve("read-mirror").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");

    assert_eq!(
        drain(
            all_nodes_scan::<NoProfile, _>(&view, OpId(0), 0),
            &NoProfile
        ),
        [a, b]
    );
    let profile = CollectProfile::new(1);
    assert_eq!(drain(all_nodes_scan(&view, OpId(0), 0), &profile), [a, b]);

    assert_eq!(
        drain(nodes_by_ids(OpId(0), vec![b, a], 0), &NoProfile),
        [b, a]
    );
    assert!(drain(empty_nodes_by_ids(OpId(0)), &profile).is_empty());

    // `phase5_sink.rs:673`: `NodesByIds::new(OpId(0), vec![n], 0)`, used unboxed.
    let src = NodesByIds::new(OpId(0), vec![a], 0);
    assert_eq!(drain(Box::new(src), &NoProfile), [a]);
}
