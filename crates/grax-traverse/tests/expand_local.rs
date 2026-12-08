//! `Expand` over a transaction's own pending state (V3 division F1). J-6 keeps `local_read` out of
//! `src/`, so these cases live here; they read the live-cursor counter, hence the feature gate.

#![cfg(feature = "control-test")]

use grax_core::{Direction, EdgeId, MemoryGovernor, NodeId, PropMap, RelTypeId};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use grax_traverse::cursor_liveness::live_cursors;
use grax_traverse::{
    Caps, EvalCell, ExecCtx, Expand, Frame, NoProfile, NodesByIds, OpId, Operator,
};

/// Drives `Expand(Outgoing)` from `from`, checking the stream is counted while live and released
/// at the end.
fn expand_from<T: Topology + ?Sized>(topo: &T, from: NodeId) -> Vec<(NodeId, EdgeId)> {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let input = Box::new(NodesByIds::new(OpId(0), vec![from], 0));
    let mut op = Expand::new(OpId(1), input, topo, 0, 1, 2, Direction::Outgoing, None);
    let mut frame = Frame::new(3, 8);
    let mut rows = Vec::new();
    while op.next(&mut frame, &ctx).expect("pull") {
        assert_eq!(live_cursors(), 1, "counted while live");
        match (frame.get(1), frame.get(2)) {
            (EvalCell::NodeRef(n), EvalCell::EdgeRef(e)) => rows.push((*n, *e)),
            other => panic!("unexpected cells {other:?}"),
        }
    }
    assert_eq!(live_cursors(), 0, "released at the end");
    rows
}

#[test]
fn expand_over_a_local_read_sees_pending_edges() {
    let target = TemporaryDatabaseTarget::reserve("expand-local").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let node = || db.create_node(Vec::new(), PropMap::new()).expect("node");
    let (a, b, c) = (node(), node(), node());
    let ab = db
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("a->b");
    let ac = db
        .create_edge(a, c, RelTypeId(0), PropMap::new())
        .expect("a->c");

    let w = db.begin_write().expect("begin write");
    w.delete_edge(ab).expect("pending delete");
    let d = w
        .create_node(Vec::new(), PropMap::new())
        .expect("pending node");
    let ad = w
        .create_edge(a, d, RelTypeId(0), PropMap::new())
        .expect("pending edge");

    let store = StoreProductTopology::new(w.local_read());
    let mut seen = expand_from(&store, a);
    seen.sort();
    let mut expected = vec![(c, ac), (d, ad)];
    expected.sort();
    assert_eq!(
        seen, expected,
        "the pending edge, not the pending-deleted one"
    );
    let selector = TopologyImpl::store(w.local_read());
    let mut through_selector = expand_from(&selector, a);
    through_selector.sort();
    assert_eq!(through_selector, seen);
    drop((store, selector));

    // Nothing from the expansion is live when the next mutation is staged.
    assert_eq!(live_cursors(), 0);
    w.create_edge(d, a, RelTypeId(0), PropMap::new())
        .expect("next staged mutation");
}
