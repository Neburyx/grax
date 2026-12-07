//! Criterion 2 (story T-1): snapshot adjacency semantics against a real database.
//! Criterion 3 (story T-3): the same matrix through a `LocalRead`, read-your-own-writes against a
//! held snapshot, and governor refusal at cursor open.

mod support;

use grax_core::{
    Direction, EdgeId, EdgeRef, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId,
};
use grax_storage::{Database, StorageError, TopologyReadProduct};
use grax_topology::{StoreProductTopology, Topology, TopologyError, TopologyImpl};
use support::TempDb;

const DIRS: [Direction; 3] = [Direction::Outgoing, Direction::Incoming, Direction::Both];
const TYPES: [Option<u32>; 4] = [None, Some(0), Some(1), Some(9)];

/// `(edge, other, ty, dir tag)` with tag 0 = `Outgoing`, 1 = `Incoming`.
type Item = (u64, u64, u32, u8);

#[derive(Clone)]
struct StoredEdge {
    id: u64,
    src: u64,
    dst: u64,
    ty: u32,
}

/// A: A->B (ty 0), A->B (ty 1, parallel), A->C (ty 0), D->A (ty 0), A->A (ty 0, self-loop),
/// B->A (ty 0). E is isolated; `missing` was never created. `extra` holds nodes created later
/// (pending in a write owner) that the matrix must also cover.
#[derive(Clone)]
struct Fixture {
    a: NodeId,
    b: NodeId,
    c: NodeId,
    d: NodeId,
    e: NodeId,
    missing: NodeId,
    extra: Vec<NodeId>,
    edges: Vec<StoredEdge>,
    ab0: u64,
    ab1: u64,
    da: u64,
    aa: u64,
    ba: u64,
}

fn build(db: &Database) -> Fixture {
    let node = || db.create_node(vec![], PropMap::new()).unwrap();
    let (a, b, c, d, e) = (node(), node(), node(), node(), node());
    let mut edges = Vec::new();
    let mut edge = |src: NodeId, dst: NodeId, ty: u32| {
        let id = db
            .create_edge(src, dst, RelTypeId(ty), PropMap::new())
            .unwrap()
            .get();
        edges.push(StoredEdge {
            id,
            src: src.get(),
            dst: dst.get(),
            ty,
        });
        id
    };
    let ab0 = edge(a, b, 0);
    let ab1 = edge(a, b, 1);
    edge(a, c, 0);
    let da = edge(d, a, 0);
    let aa = edge(a, a, 0);
    let ba = edge(b, a, 0);
    let max = [a, b, c, d, e].iter().map(|n| n.get()).max().unwrap();
    Fixture {
        a,
        b,
        c,
        d,
        e,
        missing: NodeId(max + 1_000_000),
        extra: Vec::new(),
        edges,
        ab0,
        ab1,
        da,
        aa,
        ba,
    }
}

fn tag(r: &EdgeRef) -> u8 {
    match r.dir {
        Direction::Outgoing => 0,
        Direction::Incoming => 1,
        Direction::Both => panic!("yielded EdgeRef must be primitive, got Both: {r:?}"),
    }
}

/// Drain a stream, requiring every item to be `Ok` and primitive.
fn drain(it: impl Iterator<Item = Result<EdgeRef, TopologyError>>) -> Vec<Item> {
    it.map(|r| {
        let r = r.expect("stream item");
        assert!(r.is_primitive(), "non-primitive EdgeRef {r:?}");
        (r.edge.get(), r.other.get(), r.ty.get(), tag(&r))
    })
    .collect()
}

fn sorted(mut v: Vec<Item>) -> Vec<Item> {
    v.sort_unstable();
    v
}

fn model_neighbors(f: &Fixture, n: u64, d: Direction, ty: Option<u32>) -> (Vec<Item>, Vec<Item>) {
    let ok = |t: u32| ty.is_none_or(|w| w == t);
    let mut out = Vec::new();
    let mut inc = Vec::new();
    for e in &f.edges {
        if matches!(d, Direction::Outgoing | Direction::Both) && e.src == n && ok(e.ty) {
            out.push((e.id, e.dst, e.ty, 0));
        }
        if matches!(d, Direction::Incoming | Direction::Both)
            && e.dst == n
            && ok(e.ty)
            && !(matches!(d, Direction::Both) && e.src == n)
        {
            inc.push((e.id, e.src, e.ty, 1));
        }
    }
    (sorted(out), sorted(inc))
}

fn model_between(f: &Fixture, from: u64, into: u64, d: Direction, ty: Option<u32>) -> Vec<Item> {
    let ok = |t: u32| ty.is_none_or(|w| w == t);
    let mut v = Vec::new();
    for e in &f.edges {
        if matches!(d, Direction::Outgoing | Direction::Both)
            && e.src == from
            && e.dst == into
            && ok(e.ty)
        {
            v.push((e.id, into, e.ty, 0));
        }
        if matches!(d, Direction::Incoming | Direction::Both)
            && e.src == into
            && e.dst == from
            && ok(e.ty)
            && !(matches!(d, Direction::Both) && from == into)
        {
            v.push((e.id, into, e.ty, 1));
        }
    }
    sorted(v)
}

/// The full criterion-2 matrix over any topology seeing exactly the fixture's committed state.
fn assert_adjacency_matrix<T: Topology>(topo: &T, f: &Fixture) {
    let mut nodes = vec![f.a, f.b, f.c, f.d, f.e, f.missing];
    nodes.extend(&f.extra);
    for &n in &nodes {
        for d in DIRS {
            for ty in TYPES {
                let t = ty.map(RelTypeId);
                let items = drain(topo.neighbors(n, d, t).unwrap());
                let split = items.iter().position(|i| i.3 == 1).unwrap_or(items.len());
                assert!(
                    items[split..].iter().all(|i| i.3 == 1),
                    "outgoing items must precede incoming: {n:?} {d:?} {ty:?} {items:?}"
                );
                let (want_out, want_in) = model_neighbors(f, n.get(), d, ty);
                assert_eq!(
                    sorted(items[..split].to_vec()),
                    want_out,
                    "out {n:?} {d:?} {ty:?}"
                );
                assert_eq!(
                    sorted(items[split..].to_vec()),
                    want_in,
                    "in {n:?} {d:?} {ty:?}"
                );

                let degree = topo.degree(n, d, t).unwrap();
                assert_eq!(degree, items.len() as u64, "degree {n:?} {d:?} {ty:?}");
            }
        }
        for ty in TYPES {
            let t = ty.map(RelTypeId);
            let out = topo.degree(n, Direction::Outgoing, t).unwrap();
            let inc = topo.degree(n, Direction::Incoming, t).unwrap();
            let self_loops = f
                .edges
                .iter()
                .filter(|e| e.src == n.get() && e.dst == n.get() && ty.is_none_or(|w| w == e.ty))
                .count() as u64;
            assert_eq!(
                topo.degree(n, Direction::Both, t).unwrap(),
                out + inc - self_loops,
                "Both degree = out + in - self_loops for {n:?} {ty:?}"
            );
        }
        for &into in &nodes {
            for d in DIRS {
                for ty in TYPES {
                    let got = sorted(drain(
                        topo.edges_between(n, into, d, ty.map(RelTypeId)).unwrap(),
                    ));
                    assert_eq!(
                        got,
                        model_between(f, n.get(), into.get(), d, ty),
                        "edges_between {n:?}->{into:?} {d:?} {ty:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn snapshot_adjacency_matrix() {
    let tmp = TempDb::new("adjacency");
    let f = build(tmp.db());
    let topo = StoreProductTopology::new(tmp.db().snapshot_read().unwrap());
    assert_adjacency_matrix(&topo, &f);

    let (a, b) = (f.a.get(), f.b.get());
    let both = |n: NodeId, t: Option<u32>| {
        drain(
            topo.neighbors(n, Direction::Both, t.map(RelTypeId))
                .unwrap(),
        )
    };

    // Self-loop: once per one-direction scan, once (as Outgoing) under Both.
    let count = |items: &[Item], edge: u64| items.iter().filter(|i| i.0 == edge).count();
    let out = drain(topo.neighbors(f.a, Direction::Outgoing, None).unwrap());
    let inc = drain(topo.neighbors(f.a, Direction::Incoming, None).unwrap());
    let all = both(f.a, None);
    assert_eq!(count(&out, f.aa), 1);
    assert_eq!(count(&inc, f.aa), 1);
    assert_eq!(count(&all, f.aa), 1);
    assert!(
        all.contains(&(f.aa, a, 0, 0)),
        "self-loop under Both is Outgoing"
    );
    assert_eq!((out.len(), inc.len(), all.len()), (4, 3, 6));
    assert_eq!(topo.degree(f.a, Direction::Both, None).unwrap(), 6);

    // Typed vs untyped filtering.
    assert_eq!(both(f.a, Some(1)), vec![(f.ab1, b, 1, 0)]);
    assert_eq!(
        topo.degree(f.a, Direction::Both, Some(RelTypeId(0)))
            .unwrap(),
        5
    );
    assert!(both(f.a, Some(9)).is_empty());

    // Pair lookups in both orientations over the one pair index.
    let between = |from: NodeId, into: NodeId, d: Direction, t: Option<u32>| {
        sorted(drain(
            topo.edges_between(from, into, d, t.map(RelTypeId)).unwrap(),
        ))
    };
    assert_eq!(
        between(f.a, f.b, Direction::Outgoing, None),
        sorted(vec![(f.ab0, b, 0, 0), (f.ab1, b, 1, 0)])
    );
    assert_eq!(
        between(f.a, f.b, Direction::Outgoing, Some(1)),
        vec![(f.ab1, b, 1, 0)]
    );
    assert_eq!(
        between(f.b, f.a, Direction::Incoming, None),
        sorted(vec![(f.ab0, a, 0, 1), (f.ab1, a, 1, 1)])
    );
    assert_eq!(
        between(f.a, f.b, Direction::Incoming, None),
        vec![(f.ba, b, 0, 1)]
    );
    assert_eq!(
        between(f.a, f.b, Direction::Both, None),
        sorted(vec![(f.ab0, b, 0, 0), (f.ab1, b, 1, 0), (f.ba, b, 0, 1)])
    );
    assert_eq!(
        between(f.a, f.a, Direction::Both, None),
        vec![(f.aa, a, 0, 0)]
    );
    assert_eq!(
        between(f.a, f.a, Direction::Outgoing, None),
        vec![(f.aa, a, 0, 0)]
    );
    assert_eq!(
        between(f.a, f.a, Direction::Incoming, None),
        vec![(f.aa, a, 0, 1)]
    );
    assert_eq!(
        between(f.a, f.d, Direction::Both, None),
        vec![(f.da, f.d.get(), 0, 1)]
    );
}

#[test]
fn missing_and_isolated_nodes_are_empty() {
    let tmp = TempDb::new("adjacency-empty");
    let f = build(tmp.db());
    let topo = StoreProductTopology::new(tmp.db().snapshot_read().unwrap());
    for n in [f.e, f.missing] {
        for d in DIRS {
            for ty in TYPES {
                let t = ty.map(RelTypeId);
                assert!(drain(topo.neighbors(n, d, t).unwrap()).is_empty());
                assert_eq!(topo.degree(n, d, t).unwrap(), 0);
                for other in [f.a, f.e, f.missing] {
                    assert!(drain(topo.edges_between(n, other, d, t).unwrap()).is_empty());
                    assert!(drain(topo.edges_between(other, n, d, t).unwrap()).is_empty());
                }
            }
        }
    }
}

#[test]
fn local_read_adjacency_matrix() {
    let tmp = TempDb::new("adjacency-local");
    let f = build(tmp.db());
    let write = tmp.db().begin_write().unwrap();
    {
        let product = StoreProductTopology::new(write.local_read());
        assert_adjacency_matrix(&product, &f);
        let selected = TopologyImpl::store(write.local_read());
        assert_adjacency_matrix(&selected, &f);
    }
    write.rollback();
}

#[test]
fn local_read_observes_pending_writes_snapshot_does_not() {
    let tmp = TempDb::new("adjacency-ryow");
    let f = build(tmp.db());
    let snapshot = StoreProductTopology::new(tmp.db().snapshot_read().unwrap());

    let write = tmp.db().begin_write().unwrap();
    let mut pending = f.clone();
    let mut create = |src: NodeId, dst: NodeId, ty: u32| {
        let id = write
            .create_edge(src, dst, RelTypeId(ty), PropMap::new())
            .unwrap()
            .get();
        pending.edges.push(StoredEdge {
            id,
            src: src.get(),
            dst: dst.get(),
            ty,
        });
        id
    };
    let bc = create(f.b, f.c, 0);
    // C already has the committed incoming A->C, so the pending self-loop meets both directions.
    let cc = create(f.c, f.c, 1);
    let new_node = write.create_node(vec![], PropMap::new()).unwrap();
    let fa = create(new_node, f.a, 0);
    write.delete_edge(EdgeId(f.ab0)).unwrap();
    pending.edges.retain(|e| e.id != f.ab0);
    pending.extra.push(new_node);
    let pending_ids = [bc, cc, fa];

    {
        let local = StoreProductTopology::new(write.local_read());
        assert_adjacency_matrix(&local, &pending);

        let (c, ty1) = (f.c.get(), Some(RelTypeId(1)));
        let both = drain(local.neighbors(f.c, Direction::Both, None).unwrap());
        assert_eq!(both.iter().filter(|i| i.0 == cc).count(), 1);
        assert!(
            both.contains(&(cc, c, 1, 0)),
            "pending self-loop is Outgoing"
        );
        let out = local.degree(f.c, Direction::Outgoing, None).unwrap();
        let inc = local.degree(f.c, Direction::Incoming, None).unwrap();
        assert_eq!(
            local.degree(f.c, Direction::Both, None).unwrap(),
            out + inc - 1
        );
        assert_eq!(both.len() as u64, out + inc - 1);
        assert_eq!(
            drain(local.edges_between(f.c, f.c, Direction::Both, ty1).unwrap()),
            vec![(cc, c, 1, 0)]
        );
        let a_out = drain(local.neighbors(f.a, Direction::Outgoing, None).unwrap());
        assert!(
            a_out.iter().all(|i| i.0 != f.ab0),
            "pending delete observed"
        );
    }

    // The snapshot held from before the write began sees none of the pending effects.
    assert_adjacency_matrix(&snapshot, &f);
    for n in [f.a, f.b, f.c, new_node] {
        let seen = drain(snapshot.neighbors(n, Direction::Both, None).unwrap());
        assert!(seen.iter().all(|i| !pending_ids.contains(&i.0)));
    }
    assert!(drain(snapshot.neighbors(new_node, Direction::Both, None).unwrap()).is_empty());
    let a_out = drain(snapshot.neighbors(f.a, Direction::Outgoing, None).unwrap());
    assert!(a_out.iter().any(|i| i.0 == f.ab0));

    write.rollback();
}

/// `neighbors` must refuse at open with a typed storage error and leave nothing charged.
fn assert_refused<T: Topology>(topo: &T, governor: &MemoryGovernor, n: NodeId, d: Direction) {
    match topo.neighbors(n, d, None) {
        Err(TopologyError::Storage(StorageError::Resource(limit))) => {
            assert_eq!(limit.owner, MemoryOwner::Query);
            assert_eq!(limit.requested, 4096);
        }
        Err(other) => panic!("expected a governor refusal for {d:?}, got {other}"),
        Ok(_) => panic!("governor refusal for {d:?} surfaced as a stream"),
    }
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
}

fn refusal_matrix<R: TopologyReadProduct>(read: impl Fn() -> R, a: NodeId) {
    let tiny = MemoryGovernor::new(1024);
    let product = StoreProductTopology::with_governor(read(), tiny.clone());
    let selected = TopologyImpl::store_with_governor(read(), tiny.clone());
    for d in DIRS {
        assert_refused(&product, &tiny, a, d);
        assert_refused(&selected, &tiny, a, d);
    }
    // Room for exactly one cursor: `Both` opens and charges outgoing, then incoming is refused;
    // the opened outgoing cursor must drop with the failed call.
    let one = MemoryGovernor::new(4096);
    let product = StoreProductTopology::with_governor(read(), one.clone());
    assert_refused(&product, &one, a, Direction::Both);
}

#[test]
fn governor_refusal_at_cursor_open_is_an_error() {
    let tmp = TempDb::new("adjacency-refusal");
    let f = build(tmp.db());
    refusal_matrix(|| tmp.db().snapshot_read().unwrap(), f.a);
    let write = tmp.db().begin_write().unwrap();
    refusal_matrix(|| write.local_read(), f.a);
    write.rollback();
}

/// A non-governor open failure: `LocalRead` reads refuse while their write owner is ingesting.
fn assert_ingest_refused<T: Topology>(topo: &T, a: NodeId, b: NodeId) {
    let refused = |r: Result<(), TopologyError>| {
        matches!(
            r,
            Err(TopologyError::Storage(StorageError::BulkIngestActive))
        )
    };
    for d in DIRS {
        match topo.neighbors(a, d, None) {
            Err(TopologyError::Storage(StorageError::BulkIngestActive)) => {}
            Err(other) => panic!("expected BulkIngestActive for {d:?}, got {other}"),
            Ok(_) => panic!("ingest refusal for {d:?} surfaced as a stream"),
        }
        assert!(refused(topo.degree(a, d, None).map(drop)), "degree {d:?}");
        assert!(
            refused(topo.edges_between(a, b, d, None).map(drop)),
            "edges_between {d:?}"
        );
    }
}

#[test]
fn ingest_policy_refusal_at_open_is_an_error() {
    let tmp = TempDb::new("adjacency-ingest");
    let f = build(tmp.db());
    let write = tmp.db().begin_write().unwrap();
    write
        .ingest(|_batch| {
            // Every refusal happens before a table opens, so no cursor outlives either `LocalRead`.
            assert_ingest_refused(&StoreProductTopology::new(write.local_read()), f.a, f.b);
            assert_ingest_refused(&TopologyImpl::store(write.local_read()), f.a, f.b);
            Ok(())
        })
        .unwrap();
    // After `ingest` returns the same write owner reads normally again.
    let topo = StoreProductTopology::new(write.local_read());
    assert_adjacency_matrix(&topo, &f);
    drop(topo);
    write.rollback();
}
