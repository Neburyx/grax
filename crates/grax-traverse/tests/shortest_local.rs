//! `ShortestPath` over a transaction's own pending state, and over both snapshot backings (V3b
//! division F4). J-6 keeps `local_read` out of `src/`, so these cases live here; they read the
//! live-cursor counter, hence the feature gate.

#![cfg(feature = "control-test")]

use grax_core::{Direction, EdgeId, MemoryGovernor, NodeId, PropMap, RelTypeId};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use grax_traverse::cursor_liveness::live_cursors;
use grax_traverse::{
    Caps, EvalCell, ExecCtx, Frame, NoProfile, NodesByIds, OpId, Operator, ShortestPath,
};

type Path = (Vec<NodeId>, Vec<EdgeId>);

/// The shortest path from `from` to `to` (at most 4 relationships), or none; no stream is open
/// after the row or at the end.
fn shortest<T: Topology + ?Sized>(
    topo: &T,
    from: NodeId,
    to: NodeId,
    direction: Direction,
) -> Option<Path> {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mut frame = Frame::new(3, 8);
    let mut bind_to = NodesByIds::new(OpId(0), vec![to], 1);
    assert!(Operator::next(&mut bind_to, &mut frame, &ctx).expect("bind to"));
    let input = Box::new(NodesByIds::new(OpId(1), vec![from], 0));
    let mut op = ShortestPath::new(OpId(2), input, topo, 0, 1, 2, direction, None, 4);
    let mut path = None;
    while op.next(&mut frame, &ctx).expect("pull") {
        assert_eq!(live_cursors(), 0, "no stream outlives its row");
        match frame.get(2) {
            EvalCell::PathRef { nodes, edges } => {
                assert_eq!(nodes.len(), edges.len() + 1, "k+1");
                assert!(path.replace((nodes.clone(), edges.clone())).is_none());
            }
            other => panic!("not a path: {other:?}"),
        }
    }
    assert_eq!(live_cursors(), 0, "released at the end");
    path
}

/// Nodes a, b, c, d, t with a→b→c→t and a→d→t, committed in that order.
fn committed(tag: &str) -> (OwnedTemporaryDatabase<Database>, Vec<NodeId>, Vec<EdgeId>) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let n: Vec<NodeId> = (0..5)
        .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"))
        .collect();
    let e = [(0, 1), (1, 2), (2, 4), (0, 3), (3, 4)]
        .iter()
        .map(|&(f, t)| {
            db.create_edge(n[f], n[t], RelTypeId(0), PropMap::new())
                .expect("edge")
        })
        .collect();
    (owned, n, e)
}

#[test]
fn shortest_path_over_a_local_read_sees_pending_edges() {
    let (owned, n, e) = committed("shortest-local");
    let db = owned.handle();
    let (a, b, c, d, t) = (n[0], n[1], n[2], n[3], n[4]);
    let out = Direction::Outgoing;
    let snapshot = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    assert_eq!(
        shortest(&snapshot, a, t, out),
        Some((vec![a, d, t], vec![e[3], e[4]]))
    );

    let w = db.begin_write().expect("begin write");
    w.delete_edge(e[4]).expect("pending delete");
    let store = StoreProductTopology::new(w.local_read());
    let selector = TopologyImpl::store(w.local_read());
    let around = Some((vec![a, b, c, t], vec![e[0], e[1], e[2]]));
    assert_eq!(shortest(&store, a, t, out), around, "d→t is deleted");
    assert_eq!(shortest(&selector, a, t, out), around);
    drop((store, selector));

    // `shortest` has seen no stream live at its end, so the next mutation stages over none.
    let at = w
        .create_edge(a, t, RelTypeId(0), PropMap::new())
        .expect("pending edge");
    let store = StoreProductTopology::new(w.local_read());
    let selector = TopologyImpl::store(w.local_read());
    let direct = Some((vec![a, t], vec![at]));
    assert_eq!(shortest(&store, a, t, out), direct, "the pending a→t");
    assert_eq!(shortest(&selector, a, t, out), direct);
}

#[test]
fn both_snapshot_backings_give_the_same_path() {
    let (owned, n, e) = committed("shortest-backings");
    let db = owned.handle();
    let (a, d, t) = (n[0], n[3], n[4]);
    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    let cases = [
        (a, t, Direction::Outgoing, (vec![a, d, t], vec![e[3], e[4]])),
        (t, a, Direction::Incoming, (vec![t, d, a], vec![e[4], e[3]])),
    ];
    for (from, to, direction, expected) in cases {
        let path = shortest(&store, from, to, direction);
        assert_eq!(path, Some(expected), "{direction:?}");
        assert_eq!(shortest(&selector, from, to, direction), path);
    }
}
