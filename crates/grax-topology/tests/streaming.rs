//! Criterion 4 (story T-4): per-direction release of cursors and governor charges on a real
//! database, and the auto-trait split between snapshot- and `LocalRead`-backed streams.

mod support;

use grax_core::{Direction, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId};
use grax_storage::{SnapshotRead, StorageError, TopologyReadProduct};
use grax_topology::{Neighbors, StoreProductTopology, Topology, TopologyError, TopologyImpl};
use support::TempDb;

const CURSOR_BYTES: usize = 4096;

/// Node A with two outgoing (A->B, A->C) and two incoming (B->A, C->A) edges.
fn build(tmp: &TempDb) -> NodeId {
    let db = tmp.db();
    let node = || db.create_node(vec![], PropMap::new()).unwrap();
    let (a, b, c) = (node(), node(), node());
    for (src, dst) in [(a, b), (a, c), (b, a), (c, a)] {
        db.create_edge(src, dst, RelTypeId(0), PropMap::new())
            .unwrap();
    }
    a
}

fn assert_release_steps<R: TopologyReadProduct>(read: R, a: NodeId) {
    let governor = MemoryGovernor::new(1 << 20);
    let charged = || governor.in_use_by(MemoryOwner::Query);
    let topo = StoreProductTopology::with_governor(read, governor.clone());

    let mut both = topo.neighbors(a, Direction::Both, None).unwrap();
    assert_eq!(charged(), 2 * CURSOR_BYTES);
    for _ in 0..2 {
        let item = both.next().unwrap().unwrap();
        assert_eq!(item.dir, Direction::Outgoing);
    }
    // The outgoing cursor has not reported its end yet.
    assert_eq!(charged(), 2 * CURSOR_BYTES);
    let item = both.next().unwrap().unwrap();
    assert_eq!(item.dir, Direction::Incoming);
    assert_eq!(charged(), CURSOR_BYTES, "outgoing released at its end");
    assert_eq!(both.next().unwrap().unwrap().dir, Direction::Incoming);
    assert!(both.next().is_none());
    assert_eq!(
        charged(),
        0,
        "incoming released at its end, stream still alive"
    );
    assert!(both.next().is_none());
    assert_eq!(charged(), 0);
    drop(both);

    let mut out = topo.neighbors(a, Direction::Outgoing, None).unwrap();
    assert_eq!(charged(), CURSOR_BYTES);
    assert_eq!(out.by_ref().count(), 2);
    assert_eq!(charged(), 0, "released at its end, before drop");
    drop(out);
}

#[test]
fn both_stream_releases_each_direction_at_eof() {
    let tmp = TempDb::new("streaming-release");
    let a = build(&tmp);
    assert_release_steps(tmp.db().snapshot_read().unwrap(), a);
    let write = tmp.db().begin_write().unwrap();
    assert_release_steps(write.local_read(), a);
    write.rollback();
}

fn send_static<T: Send + 'static>() {}

#[test]
fn snapshot_stream_is_send_static() {
    send_static::<Neighbors<'static, grax_storage::AdjCursor>>();
    send_static::<<StoreProductTopology<SnapshotRead> as Topology>::Neighbors<'static>>();
    send_static::<<TopologyImpl<SnapshotRead> as Topology>::Neighbors<'static>>();

    // A live snapshot stream moves to another thread and drains there.
    let tmp = TempDb::new("streaming-send");
    let a = build(&tmp);
    let topo = TopologyImpl::store(tmp.db().snapshot_read().unwrap());
    let stream = topo.neighbors(a, Direction::Both, None).unwrap();
    let count = std::thread::scope(|s| {
        s.spawn(move || stream.map(Result::unwrap).count())
            .join()
            .unwrap()
    });
    assert_eq!(count, 4);
}

/// Safe not-`Send` assertion without macros: `AmbiguousIfSend::check(&value)` resolves only when
/// exactly one impl applies. For a `Send` type both impls apply, the marker `M` is ambiguous, and
/// the call fails to compile (E0283), so this file compiling proves the argument is not `Send`.
trait AmbiguousIfSend<M> {
    fn check(&self) {}
}

impl<T: ?Sized> AmbiguousIfSend<()> for T {}

struct IsSend;

impl<T: ?Sized + Send> AmbiguousIfSend<IsSend> for T {}

#[test]
fn local_stream_is_not_send() {
    let tmp = TempDb::new("streaming-not-send");
    let a = build(&tmp);
    let write = tmp.db().begin_write().unwrap();
    {
        // One `LocalRead` serves every live cursor: each `LocalRead` value caches its own per-table
        // owner, so cursors over one value share it, while a second value would re-open the table.
        let topo = TopologyImpl::store(write.local_read());
        let mut both = topo.neighbors(a, Direction::Both, None).unwrap();
        let mut out = topo.neighbors(a, Direction::Outgoing, None).unwrap();
        AmbiguousIfSend::check(&both);
        AmbiguousIfSend::check(&out);
        let raw = topo.read().out_cursor(a.get(), None, None).unwrap();

        let (mut n_both, mut n_out) = (0, 0);
        loop {
            let b = both.next().map(Result::unwrap);
            let o = out.next().map(Result::unwrap);
            n_both += usize::from(b.is_some());
            n_out += usize::from(o.is_some());
            if b.is_none() && o.is_none() {
                break;
            }
        }
        assert_eq!((n_both, n_out), (4, 2));
        assert_eq!(raw.map(Result::unwrap).count(), 2);
    }
    write.rollback();
}

/// Three relationships A->B (types 0, 0, 1), two B->A and a self-loop on A, with their ids in that
/// creation order.
fn build_pair(tmp: &TempDb) -> (NodeId, NodeId, Vec<EdgeId>) {
    let db = tmp.db();
    let node = || db.create_node(vec![], PropMap::new()).unwrap();
    let (a, b) = (node(), node());
    let edges = [
        (a, b, 1),
        (a, b, 0),
        (a, b, 0),
        (b, a, 0),
        (b, a, 0),
        (a, a, 0),
    ]
    .into_iter()
    .map(|(src, dst, ty)| {
        db.create_edge(src, dst, RelTypeId(ty), PropMap::new())
            .unwrap()
    })
    .collect();
    (a, b, edges)
}

fn assert_pair_streams<R: TopologyReadProduct>(read: R, a: NodeId, b: NodeId) {
    let governor = MemoryGovernor::new(1 << 20);
    let charged = || governor.in_use_by(MemoryOwner::Query);
    let topo = StoreProductTopology::with_governor(read, governor.clone());
    for (d, cursors) in [
        (Direction::Outgoing, 1),
        (Direction::Incoming, 1),
        (Direction::Both, 2),
    ] {
        let mut stream = topo.edges_between(a, b, d, None).unwrap();
        assert!(matches!(stream, Neighbors::Store(_)), "{d:?}");
        assert_eq!(charged(), cursors * CURSOR_BYTES, "{d:?}");
        stream.next().unwrap().unwrap();
        assert_eq!(charged(), cursors * CURSOR_BYTES, "{d:?}");
        for item in stream.by_ref() {
            item.unwrap();
        }
        assert_eq!(charged(), 0, "{d:?}: released at the end, before drop");
    }
}

#[test]
fn a_pair_lookup_streams_and_is_charged() {
    let tmp = TempDb::new("streaming-pair");
    let (a, b, _) = build_pair(&tmp);
    assert_pair_streams(tmp.db().snapshot_read().unwrap(), a, b);
    let write = tmp.db().begin_write().unwrap();
    assert_pair_streams(write.local_read(), a, b);
    write.rollback();
}

fn assert_pair_refused<R: TopologyReadProduct>(read: R, a: NodeId, b: NodeId) {
    let governor = MemoryGovernor::new(CURSOR_BYTES - 1);
    let topo = StoreProductTopology::with_governor(read, governor.clone());
    for d in [Direction::Outgoing, Direction::Incoming, Direction::Both] {
        match topo.edges_between(a, b, d, None).map(drop) {
            Err(TopologyError::Storage(StorageError::Resource(limit))) => {
                assert_eq!(limit.owner, MemoryOwner::Query);
                assert_eq!(limit.requested, CURSOR_BYTES);
            }
            other => panic!("expected a governor refusal for {d:?}, got {other:?}"),
        }
        assert_eq!(governor.in_use(), 0);
    }
}

#[test]
fn a_pair_lookup_is_refused_without_room_for_a_cursor() {
    let tmp = TempDb::new("streaming-pair-refused");
    let (a, b, _) = build_pair(&tmp);
    assert_pair_refused(tmp.db().snapshot_read().unwrap(), a, b);
    let write = tmp.db().begin_write().unwrap();
    assert_pair_refused(write.local_read(), a, b);
    write.rollback();
}

/// Every item, in stream order: outgoing before incoming, each by type and then relationship.
fn assert_pair_items<R: TopologyReadProduct>(read: R, a: NodeId, b: NodeId, e: &[EdgeId]) {
    use Direction::{Both, Incoming as In, Outgoing as Out};
    let topo = StoreProductTopology::new(read);
    let items = |from, into: NodeId, d, ty: Option<u32>| {
        topo.edges_between(from, into, d, ty.map(RelTypeId))
            .unwrap()
            .map(|item| {
                let item = item.unwrap();
                assert_eq!(item.other, into);
                (item.edge, item.ty.0, matches!(item.dir, Out))
            })
            .collect::<Vec<_>>()
    };
    let out = vec![(e[1], 0, true), (e[2], 0, true), (e[0], 1, true)];
    let inc = vec![(e[3], 0, false), (e[4], 0, false)];
    assert_eq!(items(a, b, Out, None), out);
    assert_eq!(items(a, b, In, None), inc);
    assert_eq!(items(a, b, Both, None), [out.clone(), inc.clone()].concat());
    assert_eq!(items(a, b, Out, Some(1)), vec![(e[0], 1, true)]);
    assert_eq!(items(a, b, Both, Some(0)), [&out[..2], &inc[..]].concat());
    assert_eq!(items(a, a, Both, None), vec![(e[5], 0, true)]);
    assert_eq!(items(a, a, Out, None), vec![(e[5], 0, true)]);
    assert_eq!(items(a, a, In, None), vec![(e[5], 0, false)]);
}

#[test]
fn a_pair_lookup_yields_each_direction_in_key_order() {
    let tmp = TempDb::new("streaming-pair-items");
    let (a, b, e) = build_pair(&tmp);
    assert_pair_items(tmp.db().snapshot_read().unwrap(), a, b, &e);
    let write = tmp.db().begin_write().unwrap();
    assert_pair_items(write.local_read(), a, b, &e);
    // A write's own relationship is in its local read.
    let added = write
        .create_edge(b, a, RelTypeId(1), PropMap::new())
        .unwrap();
    let topo = StoreProductTopology::new(write.local_read());
    let got: Vec<_> = topo
        .edges_between(a, b, Direction::Incoming, Some(RelTypeId(1)))
        .unwrap()
        .map(|item| item.unwrap().edge)
        .collect();
    assert_eq!(got, [added]);
    drop(topo);
    write.rollback();
}
