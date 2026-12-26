//! Shortest path: a breadth-first search between two bound nodes.

use std::collections::{HashMap, VecDeque};
use std::mem::size_of;

use grax_core::{
    Direction, EdgeId, MemoryGovernor, MemoryOwner, NodeId, RelTypeId, Reservation, ResourceLimit,
};
use grax_topology::Topology;

use crate::cell::EvalCell;
use crate::cursor;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator, Pace};
use crate::frame::Frame;
use crate::profile::ProfileSink;
use crate::varlen::check_path_len;

/// The nodes a search holds before its first doubling.
const CAP0: usize = 8;

type Parent = Option<(NodeId, EdgeId)>;

/// A path's nodes and edges, in walk order.
type Path = (Vec<NodeId>, Vec<EdgeId>);

/// An upper bound on the search state for `cap` visited nodes: the hashed visited map (at least
/// twice `cap` buckets, each an entry and a control byte, plus one trailing control group) and
/// `cap` queue slots. Saturates, so a size that cannot be computed is a refused reservation.
pub(crate) fn search_bytes(cap: usize) -> usize {
    const CONTROL_GROUP: usize = 16;
    let table = cap
        .checked_mul(2)
        .map(|buckets| buckets.max(4))
        .and_then(usize::checked_next_power_of_two)
        .and_then(|buckets| buckets.checked_mul(size_of::<(NodeId, Parent)>() + 1))
        .and_then(|bytes| bytes.checked_add(CONTROL_GROUP));
    let queue = cap.checked_mul(size_of::<(NodeId, usize)>());
    table
        .zip(queue)
        .and_then(|(table, queue)| table.checked_add(queue))
        .unwrap_or(usize::MAX)
}

/// One row's search: the FIFO frontier (each node with its depth) and the visited map (each node
/// with the edge it was first reached through; `None` for the start), charged for `cap` nodes.
struct Search {
    queue: VecDeque<(NodeId, usize)>,
    parents: HashMap<NodeId, Parent>,
    cap: usize,
    reservation: Reservation,
}

impl Search {
    fn start(from: NodeId, governor: &MemoryGovernor) -> Result<Search, TraverseError> {
        let reservation = governor.try_reserve(MemoryOwner::Query, search_bytes(CAP0))?;
        let mut search = Search {
            queue: VecDeque::new(),
            parents: HashMap::new(),
            cap: 0,
            reservation,
        };
        search.allocate(CAP0, governor)?;
        search.parents.insert(from, None);
        search.queue.push_back((from, 0));
        Ok(search)
    }

    /// Grows both buffers to hold `cap` nodes; the bytes are already charged.
    fn allocate(&mut self, cap: usize, governor: &MemoryGovernor) -> Result<(), TraverseError> {
        let refused = |_| {
            TraverseError::Resource(ResourceLimit {
                owner: MemoryOwner::Query,
                requested: search_bytes(cap),
                in_use: governor.in_use(),
                cap: governor.cap(),
            })
        };
        self.parents
            .try_reserve(cap - self.parents.len())
            .map_err(refused)?;
        self.queue
            .try_reserve_exact(cap - self.queue.len())
            .map_err(refused)?;
        self.cap = cap;
        Ok(())
    }

    /// Marks `node` visited through `parent`, charging a doubling first when the state is full.
    fn discover(
        &mut self,
        node: NodeId,
        parent: (NodeId, EdgeId),
        governor: &MemoryGovernor,
    ) -> Result<(), TraverseError> {
        if self.parents.len() == self.cap {
            let next = self.cap.saturating_mul(2);
            self.reservation
                .try_grow(search_bytes(next) - search_bytes(self.cap))?;
            self.allocate(next, governor)?;
        }
        self.parents.insert(node, Some(parent));
        Ok(())
    }

    /// The path from the start to `to`, in walk order.
    fn path_to(&self, to: NodeId) -> Path {
        let mut nodes = vec![to];
        let mut edges = Vec::new();
        let mut at = to;
        while let Some(&Some((parent, edge))) = self.parents.get(&at) {
            nodes.push(parent);
            edges.push(edge);
            at = parent;
        }
        nodes.reverse();
        edges.reverse();
        (nodes, edges)
    }
}

/// For each input row, emits one shortest path (fewest relationships, at most `max`, in
/// `direction`, optionally of one type) from the node in `from` to the node in `to`, bound into
/// `path_slot` with its edges in walk order from `from`; a row with no such path emits nothing.
/// `to` is read, never written. The search is breadth-first and drains each node's relationships
/// in the topology's order, and a node keeps the first relationship it was reached through, so
/// ties go to the earlier neighbor. `from == to` is the zero-hop path, found without a search.
/// A relationship its clause has already bound is examined but not walked
/// (ADR-040); the emitted path's relationships are bound on the trail until the next poll.
///
/// The cap on `max` is checked on the first poll, before the input is pulled. Control is checked
/// before each frontier node's relationships are read (not before a zero-hop row).
///
/// The frontier and the visited set grow with the nodes reached within `max` hops, not with `max`
/// (they are not O(depth)); they are charged to `MemoryOwner::Query` before they grow, a refusal
/// being `Resource(_)`, and released before each row is returned. One relationship stream is open
/// at a time. After the input ends, or after any error, the operator holds nothing and returns
/// `Ok(false)` (crate rule R-F).
pub struct ShortestPath<'t, P, T: Topology + ?Sized> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    topology: &'t T,
    from: usize,
    to: usize,
    path_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    max: usize,
    pushed: usize,
    clause: u32,
    pace: Pace,
}

impl<'t, P, T: Topology + ?Sized> ShortestPath<'t, P, T> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        topology: &'t T,
        from: usize,
        to: usize,
        path_slot: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        max: usize,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            topology,
            from,
            to,
            path_slot,
            direction,
            rel_type,
            max,
            pushed: 0,
            clause: 0,
            pace: Pace::default(),
        }
    }

    /// The `MATCH` clause this expansion belongs to (0 unless set): it skips only relationships
    /// that clause has bound.
    pub fn in_clause(mut self, clause: u32) -> Self {
        self.clause = clause;
        self
    }

    fn fuse(&mut self, error: TraverseError) -> TraverseError {
        self.input = None;
        error
    }
}

impl<P: ProfileSink, T: Topology + ?Sized> ShortestPath<'_, P, T> {
    /// The shortest path from `from` to `to` (`from != to`, `max > 0`); the search state and its
    /// stream are dropped before this returns.
    fn search(
        &self,
        frame: &Frame,
        ctx: &ExecCtx<'_, P>,
        from: NodeId,
        to: NodeId,
    ) -> Result<Option<Path>, TraverseError> {
        let mut search = Search::start(from, ctx.governor)?;
        while let Some((node, depth)) = search.queue.pop_front() {
            ctx.check_control()?;
            let stream = cursor::adjacent(self.topology, node, self.direction, self.rel_type)?;
            for rel in stream {
                let rel = rel?;
                ctx.profile().record_work(self.id, 1);
                if frame.edge_in_scope(rel.edge, self.clause)
                    || search.parents.contains_key(&rel.other)
                {
                    continue;
                }
                search.discover(rel.other, (node, rel.edge), ctx.governor)?;
                if rel.other == to {
                    return Ok(Some(search.path_to(to)));
                }
                // A node reached at depth `max` can only end a path, so it is never expanded.
                if depth + 1 < self.max {
                    search.queue.push_back((rel.other, depth + 1));
                }
            }
        }
        Ok(None)
    }
}

impl<P: ProfileSink, T: Topology + ?Sized> Operator<P> for ShortestPath<'_, P, T> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        // Unbind the previous row's path first: the input is pulled, the input's end is seen and
        // every error after a row arises only below this point, so each finds the trail as the
        // input left it.
        for _ in 0..std::mem::take(&mut self.pushed) {
            frame.pop_edge();
        }
        // A statement's caps and `max` are fixed, so this fails on the first poll or never.
        if self.input.is_some() {
            if let Err(e) = check_path_len(self.max, ctx.caps()) {
                return Err(self.fuse(e));
            }
        }
        loop {
            if self.input.is_some() {
                if let Err(e) = self.pace.turn(ctx) {
                    return Err(self.fuse(e));
                }
            }
            let Some(input) = self.input.as_mut() else {
                return Ok(false);
            };
            match input.next(frame, ctx) {
                Ok(true) => {}
                Ok(false) => {
                    self.input = None;
                    return Ok(false);
                }
                Err(e) => return Err(self.fuse(e)),
            }
            let ends = frame
                .node_at(self.from)
                .and_then(|from| Ok((from, frame.node_at(self.to)?)));
            let (from, to) = match ends {
                Ok(ends) => ends,
                Err(e) => return Err(self.fuse(e)),
            };
            let path = if from == to {
                Some((vec![from], Vec::new()))
            } else if self.max == 0 {
                None
            } else {
                match self.search(frame, ctx, from, to) {
                    Ok(path) => path,
                    Err(e) => return Err(self.fuse(e)),
                }
            };
            if let Some((nodes, edges)) = path {
                for &edge in &edges {
                    frame.push_edge(edge, self.clause);
                }
                self.pushed = edges.len();
                frame.set_slot(self.path_slot, EvalCell::PathRef { nodes, edges });
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::{HashMap, VecDeque};
    use std::mem::size_of;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::time::Duration;

    use grax_core::{
        CancellationToken, Deadline, Direction, EdgeId, EdgeRef, MemoryGovernor, MemoryOwner,
        NodeId, PropMap, RelTypeId, Reservation,
    };
    use grax_storage::{Database, SnapshotRead};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::{StoreProductTopology, Topology, TopologyError};

    use super::{search_bytes, Parent, Path, ShortestPath, CAP0};
    use crate::cell::EvalCell;
    use crate::cursor::{self, live_cursors, Counted};
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::ops::Expand;
    use crate::pipe::ScopeMark;
    use crate::profile::{CollectProfile, ProfileSink};

    type Topo = StoreProductTopology<SnapshotRead>;

    /// A database of `n` nodes and the `edges` (node indices, type 0), each created in order. The
    /// topology is declared after the database, so a caller's binding drops it first.
    fn graph(
        tag: &str,
        n: usize,
        edges: &[(usize, usize)],
    ) -> (
        OwnedTemporaryDatabase<Database>,
        Topo,
        Vec<NodeId>,
        Vec<EdgeId>,
    ) {
        let typed: Vec<_> = edges.iter().map(|&(f, t)| (f, t, 0)).collect();
        typed_graph(tag, n, &typed)
    }

    /// As `graph`, each edge `(from, to, type)`.
    fn typed_graph(
        tag: &str,
        n: usize,
        edges: &[(usize, usize, u32)],
    ) -> (
        OwnedTemporaryDatabase<Database>,
        Topo,
        Vec<NodeId>,
        Vec<EdgeId>,
    ) {
        let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve a temporary target");
        let authority = TemporaryCleanupAuthority::new(target);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database");
        let db = owned.handle();
        let ids: Vec<NodeId> = (0..n)
            .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"))
            .collect();
        let rels = edges
            .iter()
            .map(|&(f, t, ty)| {
                db.create_edge(ids[f], ids[t], RelTypeId(ty), PropMap::new())
                    .expect("edge")
            })
            .collect();
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        (owned, topo, ids, rels)
    }

    /// Binds `from` into slot 0 and `to` into slot 1, one pair per row.
    struct Pairs<I>(I);

    impl<P: ProfileSink, I: Iterator<Item = (NodeId, NodeId)>> Operator<P> for Pairs<I> {
        fn next(&mut self, frame: &mut Frame, _: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            let Some((from, to)) = self.0.next() else {
                return Ok(false);
            };
            frame.set_slot(0, EvalCell::NodeRef(from));
            frame.set_slot(1, EvalCell::NodeRef(to));
            Ok(true)
        }
    }

    /// Drives `ShortestPath(0 → 1, path in 2, Outgoing, any type, max)` over `pairs`.
    fn drive(
        topo: &Topo,
        gov: &MemoryGovernor,
        pairs: &[(NodeId, NodeId)],
        max: usize,
    ) -> Result<(Vec<Path>, u64, u64), TraverseError> {
        let input = Box::new(Pairs(pairs.iter().copied()));
        drive_in(topo, gov, input, 0, Direction::Outgoing, None, max)
    }

    type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;

    /// Drives `ShortestPath(0 → 1, path in 2, direction, rel_type, max)` over `input` in a frame of
    /// five slots, checking on every row the k+1 rule, both ends against the bound slots, the
    /// path's edges on top of the trail, only the input's `below` streams open and the `Query`
    /// charge at its baseline; and at the end, no open cursor and an empty trail. Returns the
    /// paths, then the operator's rows and work.
    fn drive_in<'t, T: Topology + ?Sized>(
        topo: &'t T,
        gov: &MemoryGovernor,
        input: Boxed<'t>,
        below: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        max: usize,
    ) -> Result<(Vec<Path>, u64, u64), TraverseError> {
        let profile = CollectProfile::new(5);
        let ctx = ExecCtx::new(&profile, gov, Caps::default());
        let baseline = gov.in_use_by(MemoryOwner::Query);
        let mut op = ShortestPath::new(OpId(1), input, topo, 0, 1, 2, direction, rel_type, max);
        let mut frame = Frame::new(5, 8);
        let mut paths = Vec::new();
        while op.next(&mut frame, &ctx)? {
            let EvalCell::PathRef { nodes, edges } = frame.get(2) else {
                panic!("not a path: {:?}", frame.get(2));
            };
            assert_eq!(nodes.len(), edges.len() + 1, "k+1");
            let ends = (frame.node_at(0)?, frame.node_at(1)?);
            assert_eq!(
                (nodes[0], nodes[nodes.len() - 1]),
                ends,
                "from the bound ends"
            );
            assert!(frame.trail().ends_with(edges), "bound while live");
            assert_eq!(live_cursors(), below, "no stream outlives its row");
            assert_eq!(
                gov.in_use_by(MemoryOwner::Query),
                baseline,
                "released per row"
            );
            paths.push((nodes.clone(), edges.clone()));
        }
        assert_eq!(live_cursors(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), baseline);
        assert_eq!(frame.trail_len(), 0, "unbound at the end");
        Ok((paths, profile.rows_for(OpId(1)), profile.work_for(OpId(1))))
    }

    fn gov() -> MemoryGovernor {
        MemoryGovernor::new(1 << 20)
    }

    #[test]
    fn fewest_hops_wins() {
        // a=0, t=5: a 2-hop route a→s→t and a 4-hop route a→l→3→4→t, with s built first in one
        // graph and l in the other, so a non-FIFO frontier takes the long route in one of them.
        for short_first in [true, false] {
            let (s, l) = if short_first { (1, 2) } else { (2, 1) };
            let edges = [(0, 1), (0, 2), (s, 5), (l, 3), (3, 4), (4, 5)];
            let (_db, topo, n, e) = graph("shortest-fewest", 6, &edges);
            let (paths, rows, _) = drive(&topo, &gov(), &[(n[0], n[5])], 4).expect("drive");
            let (to_s, s_t) = if short_first {
                (e[0], e[2])
            } else {
                (e[1], e[2])
            };
            assert_eq!(
                paths,
                [(vec![n[0], n[s], n[5]], vec![to_s, s_t])],
                "{short_first}"
            );
            assert_eq!(rows, 1);
        }
    }

    #[test]
    fn ties_follow_the_cursor_order() {
        // a=0, b=1, c=2, m=3, t=4: two three-hop routes. Nodes are always created in that order;
        // only the edge order changes, a→b before a→c and then a→c before a→b.
        let mut middles = Vec::new();
        for ab_first in [true, false] {
            let (ab, ac) = if ab_first { (0, 1) } else { (1, 0) };
            let mut edges = [(0, 0); 5];
            edges[ab] = (0, 1);
            edges[ac] = (0, 2);
            edges[2..].copy_from_slice(&[(1, 3), (2, 3), (3, 4)]);
            let (_db, topo, n, e) = graph("shortest-ties", 5, &edges);
            let first = cursor::adjacent(&topo, n[0], Direction::Outgoing, None)
                .expect("open")
                .next()
                .expect("an entry")
                .expect("item");
            let (mid, to_mid, mid_m) = if first.other == n[1] {
                (1, e[ab], e[2])
            } else {
                (2, e[ac], e[3])
            };
            let (paths, _, _) = drive(&topo, &gov(), &[(n[0], n[4])], 3).expect("drive");
            let route = vec![n[0], n[mid], n[3], n[4]];
            assert_eq!(paths, [(route, vec![to_mid, mid_m, e[4]])], "{ab_first}");
            middles.push(mid);
        }
        // The snapshot backing yields a node's relationships in creation order, so the tie follows
        // the edge order, not the lower node id.
        assert_eq!(middles, [1, 2]);
    }

    #[test]
    fn from_equal_to_is_the_zero_hop_path() {
        let (_db, topo, n, _) = graph("shortest-zero-hop", 2, &[(0, 1)]);
        // A governor with no room: a search state would be refused.
        let none = MemoryGovernor::new(0);
        let (paths, rows, work) = drive(&topo, &none, &[(n[0], n[0])], 3).expect("drive");
        assert_eq!(paths, [(vec![n[0]], vec![])]);
        assert_eq!((rows, work), (1, 0));
    }

    #[test]
    fn no_path_yields_no_row() {
        // a→b→c→d and an isolated x.
        let (_db, topo, n, e) = graph("shortest-no-path", 5, &[(0, 1), (1, 2), (2, 3)]);
        let pairs = [(n[0], n[4]), (n[0], n[3])];
        assert_eq!(drive(&topo, &gov(), &pairs, 2).expect("drive").0, []);
        let (paths, rows, _) = drive(&topo, &gov(), &pairs, 3).expect("drive");
        assert_eq!(paths, [(vec![n[0], n[1], n[2], n[3]], e.clone())]);
        assert_eq!(rows, 1);
        let none = MemoryGovernor::new(0);
        let (paths, rows, work) = drive(&topo, &none, &[(n[0], n[1])], 0).expect("max 0");
        assert_eq!((paths.len(), rows, work), (0, 0, 0), "no search at max 0");

        // A hub with 10 leaves and an isolated x: past `CAP0` nodes, so the state doubles.
        let leaves: Vec<_> = (1..=10).map(|leaf| (0, leaf)).collect();
        let (_db, topo, n, e) = graph("shortest-fan-out", 12, &leaves);
        let pairs = [(n[0], n[11]), (n[0], n[10])];
        let (paths, rows, work) = drive(&topo, &gov(), &pairs, 1).expect("drive");
        assert_eq!(paths, [(vec![n[0], n[10]], vec![e[9]])]);
        assert_eq!((rows, work), (1, 20));
    }

    #[test]
    fn cycles_terminate_through_the_visited_set() {
        // a→b→c→a, `to` isolated: each node is expanded once; c→a is examined and skipped.
        let (_db, topo, n, _) = graph("shortest-cycle", 4, &[(0, 1), (1, 2), (2, 0)]);
        let (paths, rows, work) = drive(&topo, &gov(), &[(n[0], n[3])], 10).expect("drive");
        assert_eq!((paths.len(), rows, work), (0, 0, 3));

        // a→b, b→a, b→c: the edge back to `from` is counted and skipped, so `from` is expanded once.
        let (_db, topo, n, e) = graph("shortest-cycle-from", 4, &[(0, 1), (1, 0), (1, 2)]);
        let (paths, rows, work) = drive(&topo, &gov(), &[(n[0], n[3])], 10).expect("drive");
        assert_eq!((paths.len(), rows, work), (0, 0, 3));
        let (paths, _, _) = drive(&topo, &gov(), &[(n[0], n[2])], 10).expect("drive");
        assert_eq!(paths, [(vec![n[0], n[1], n[2]], vec![e[0], e[2]])]);
    }

    #[test]
    fn each_row_searches_its_own_bound_to() {
        // a→b→c and an isolated x.
        let (_db, topo, n, e) = graph("shortest-rows", 4, &[(0, 1), (1, 2)]);
        let (a, b, c, x) = (n[0], n[1], n[2], n[3]);
        let pairs = [(a, b), (a, c), (a, a), (a, x), (b, c)];
        let (paths, rows, work) = drive(&topo, &gov(), &pairs, 3).expect("drive");
        let expected = [
            (vec![a, b], vec![e[0]]),
            (vec![a, b, c], vec![e[0], e[1]]),
            (vec![a], vec![]),
            (vec![b, c], vec![e[1]]),
        ];
        assert_eq!(paths, expected);
        // Entries examined per row: 1, 2, 0, 2 (no path), 1.
        assert_eq!((rows, work), (4, 6));
    }

    #[test]
    fn direction_and_type_filters_choose_the_edges_walked() {
        let outgoing = Direction::Outgoing;
        let pairs = |topo: &Topo, from, to, direction, rel_type, max| {
            let input = Box::new(Pairs([(from, to)].into_iter()));
            drive_in(topo, &gov(), input, 0, direction, rel_type, max).expect("drive")
        };

        // c→b→a: walked backwards from a, forwards from c; edges in walk order either way.
        let (_db, topo, n, e) = graph("shortest-incoming", 3, &[(2, 1), (1, 0)]);
        let (a, b, c) = (n[0], n[1], n[2]);
        let from_a = pairs(&topo, a, c, Direction::Incoming, None, 3).0;
        assert_eq!(from_a, [(vec![a, b, c], vec![e[1], e[0]])]);
        let from_c = pairs(&topo, c, a, outgoing, None, 3).0;
        assert_eq!(from_c, [(vec![c, b, a], vec![e[0], e[1]])]);
        assert_eq!(pairs(&topo, a, c, outgoing, None, 3).0, []);

        // c→a (created first), a→b, b→t, c→t: under `Both` a's outgoing entry comes first, so b
        // is reached before c and ends the tie.
        let edges = [(2, 0), (0, 1), (1, 3), (2, 3)];
        let (_db, topo, n, e) = graph("shortest-both", 4, &edges);
        let (a, b, t) = (n[0], n[1], n[3]);
        let (paths, _, work) = pairs(&topo, a, t, Direction::Both, None, 3);
        assert_eq!((paths, work), (vec![(vec![a, b, t], vec![e[1], e[2]])], 3));
        assert_eq!(pairs(&topo, a, t, Direction::Incoming, None, 3).0, []);

        // a→t of type 1, and a→b→t of type 0.
        let edges = [(0, 2, 1), (0, 1, 0), (1, 2, 0)];
        let (_db, topo, n, e) = typed_graph("shortest-typed", 3, &edges);
        let (a, b, t) = (n[0], n[1], n[2]);
        let direct = vec![(vec![a, t], vec![e[0]])];
        let typed = vec![(vec![a, b, t], vec![e[1], e[2]])];
        let cases = [
            (None, 3, &direct),
            (Some(RelTypeId(0)), 3, &typed),
            (Some(RelTypeId(1)), 3, &direct),
            (Some(RelTypeId(0)), 1, &vec![]),
        ];
        for (rel_type, max, expected) in cases {
            let paths = pairs(&topo, a, t, outgoing, rel_type, max).0;
            assert_eq!(&paths, expected, "{rel_type:?} {max}");
        }
    }

    /// Records the trail at each pull of `input`, before pulling it.
    struct Probe<'t> {
        input: Boxed<'t>,
        seen: &'t RefCell<Vec<Vec<EdgeId>>>,
    }

    impl Operator<CollectProfile> for Probe<'_> {
        fn next(
            &mut self,
            frame: &mut Frame,
            ctx: &ExecCtx<'_, CollectProfile>,
        ) -> Result<bool, TraverseError> {
            self.seen.borrow_mut().push(frame.trail().to_vec());
            self.input.next(frame, ctx)
        }
    }

    /// `(a, t)` into slots 0 and 1, then `Expand` from slot 0 binding each relationship of a into
    /// slots 3 and 4.
    fn bound_upstream<'t>(topo: &'t Topo, a: NodeId, t: NodeId) -> Boxed<'t> {
        let pairs = Box::new(Pairs([(a, t)].into_iter()));
        let (out, any) = (Direction::Outgoing, None);
        Box::new(Expand::new(OpId(2), pairs, topo, 0, 3, 4, out, any))
    }

    #[test]
    fn an_edge_bound_upstream_is_not_walked() {
        // a→b→t and a→c→d→t; the upstream `Expand` binds a→b, then a→c.
        let edges = [(0, 1), (1, 4), (0, 2), (2, 3), (3, 4)];
        let (_db, topo, n, e) = graph("shortest-upstream", 5, &edges);
        let (a, b, c, d, t) = (n[0], n[1], n[2], n[3], n[4]);
        let seen = RefCell::default();
        let input = Box::new(Probe {
            input: bound_upstream(&topo, a, t),
            seen: &seen,
        });
        let out = Direction::Outgoing;
        let (paths, rows, work) = drive_in(&topo, &gov(), input, 1, out, None, 3).expect("drive");
        let expected = [
            (vec![a, c, d, t], vec![e[2], e[3], e[4]]),
            (vec![a, b, t], vec![e[0], e[1]]),
        ];
        assert_eq!(paths, expected);
        // Each row skips the bound edge: entries 2 + 1 + 1, then 2 + 1.
        assert_eq!((rows, work), (2, 7));
        // At each pull the trail holds only what the input itself bound.
        assert_eq!(*seen.borrow(), [vec![], vec![e[0]], vec![e[2]]]);

        // a→b→t only: with a→b bound there is no path.
        let (_db, topo, n, _) = graph("shortest-upstream-only", 3, &[(0, 1), (1, 2)]);
        let input = bound_upstream(&topo, n[0], n[2]);
        let (paths, rows, work) = drive_in(&topo, &gov(), input, 1, out, None, 3).expect("drive");
        assert_eq!((paths.len(), rows, work), (0, 0, 1));
    }

    #[test]
    fn a_scope_mark_makes_an_upstream_edge_usable_again() {
        let (_db, topo, n, e) = graph("shortest-scope", 3, &[(0, 1), (1, 2)]);
        let (a, b, t) = (n[0], n[1], n[2]);
        for scoped in [true, false] {
            let mut input = bound_upstream(&topo, a, t);
            if scoped {
                input = Box::new(ScopeMark::new(OpId(3), input));
            }
            let out = Direction::Outgoing;
            let (paths, _, work) = drive_in(&topo, &gov(), input, 1, out, None, 3).expect("drive");
            if scoped {
                assert_eq!((paths, work), (vec![(vec![a, b, t], vec![e[0], e[1]])], 2));
            } else {
                assert_eq!((paths.len(), work), (0, 1));
            }
        }
    }

    #[test]
    fn another_clause_may_walk_a_bound_relationship() {
        let (_db, topo, n, e) = graph("shortest-clause", 3, &[(0, 1), (1, 2)]);
        let (a, b, t) = (n[0], n[1], n[2]);
        let out = Direction::Outgoing;
        let input = bound_upstream(&topo, a, t);
        let path = ShortestPath::new(OpId(1), input, &topo, 0, 1, 2, out, None, 3).in_clause(1);
        let ctx_gov = gov();
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &ctx_gov, Caps::default());
        let mut path = path;
        let mut frame = Frame::new(5, 8);
        assert!(path.next(&mut frame, &ctx).expect("row"));
        assert!(matches!(
            frame.get(2),
            EvalCell::PathRef { nodes, edges }
                if *nodes == [a, b, t] && *edges == [e[0], e[1]]
        ));
        assert!(!path.next(&mut frame, &ctx).expect("end"));
        assert_eq!(frame.trail_len(), 0);
    }

    /// hashbrown's bucket count for a table of this usable capacity (inverse of its 7/8 rule).
    fn buckets_for(capacity: usize) -> usize {
        match capacity {
            0 => 0,
            1..=3 => 4,
            4..=7 => 8,
            _ => (capacity * 8 / 7).next_power_of_two(),
        }
    }

    #[test]
    fn the_charge_covers_the_search() {
        let mut parents: HashMap<NodeId, Parent> = HashMap::new();
        let mut queue: VecDeque<(NodeId, usize)> = VecDeque::new();
        let mut cap = CAP0;
        let mut id = 0;
        while cap <= 4096 {
            // Grown as `Search::allocate` grows them, then filled to `cap` without reallocating.
            parents.try_reserve(cap - parents.len()).expect("map");
            queue.try_reserve_exact(cap - queue.len()).expect("queue");
            let held = (parents.capacity(), queue.capacity());
            while parents.len() < cap {
                parents.insert(NodeId(id), None);
                queue.push_back((NodeId(id), 0));
                id += 1;
            }
            assert_eq!(
                (parents.capacity(), queue.capacity()),
                held,
                "{cap}: no growth"
            );
            let table = buckets_for(held.0) * (size_of::<(NodeId, Parent)>() + 1) + 16;
            let bytes = table + held.1 * size_of::<(NodeId, usize)>();
            assert!(
                bytes <= search_bytes(cap),
                "{cap}: {bytes} > {}",
                search_bytes(cap)
            );
            cap *= 2;
        }
        for cap in [usize::MAX / 2, usize::MAX] {
            assert_eq!(search_bytes(cap), usize::MAX, "{cap} saturates");
        }
    }

    /// What the fake does on its `k`-th `neighbors` call (counted from 1), after sampling.
    #[derive(Clone, Copy)]
    enum Trip {
        Never,
        Cancel(usize),
        Panic(usize),
        FailOpen(usize),
        FailItem(usize),
    }

    /// Node `n`'s relationships are `adj[n]` as `(edge, other)`. Every `neighbors` call first records
    /// the `Query` charge and the open cursors, then acts on `trip`; a `Panic` stream panics when
    /// read past its entries, so it is open (and counted) during the unwind. It charges nothing.
    struct Fake {
        adj: Vec<Vec<(u64, u64)>>,
        gov: MemoryGovernor,
        token: CancellationToken,
        trip: Trip,
        seen: RefCell<Vec<(usize, usize)>>,
    }

    impl Fake {
        fn new(adj: Vec<Vec<(u64, u64)>>, gov: &MemoryGovernor, trip: Trip) -> Self {
            Self {
                adj,
                gov: gov.clone(),
                token: CancellationToken::new(),
                trip,
                seen: RefCell::default(),
            }
        }

        fn calls(&self) -> usize {
            self.seen.borrow().len()
        }
    }

    type Stream<'read> = Box<dyn Iterator<Item = Result<EdgeRef, TopologyError>> + 'read>;

    impl Topology for Fake {
        type Neighbors<'read> = Stream<'read>;

        fn neighbors(
            &self,
            n: NodeId,
            _: Direction,
            _: Option<RelTypeId>,
        ) -> Result<Stream<'_>, TopologyError> {
            let sample = (self.gov.in_use_by(MemoryOwner::Query), live_cursors());
            self.seen.borrow_mut().push(sample);
            let call = self.calls();
            let rel = |&(edge, other): &(u64, u64)| {
                Ok(EdgeRef {
                    edge: EdgeId(edge),
                    other: NodeId(other),
                    ty: RelTypeId(0),
                    dir: Direction::Outgoing,
                })
            };
            let mut items: Vec<_> = self.adj[n.0 as usize].iter().map(rel).collect();
            match self.trip {
                Trip::Cancel(k) if k == call => self.token.cancel(),
                Trip::Panic(k) if k == call => {
                    let past_the_end = std::iter::from_fn(move || panic!("stream of call {call}"));
                    return Ok(Box::new(items.into_iter().chain(past_the_end)));
                }
                Trip::FailOpen(k) if k == call => return Err(TopologyError::MissingNode(n)),
                Trip::FailItem(k) if k == call => items.push(Err(TopologyError::MissingNode(n))),
                _ => {}
            }
            Ok(Box::new(items.into_iter()))
        }

        fn degree(
            &self,
            _: NodeId,
            _: Direction,
            _: Option<RelTypeId>,
        ) -> Result<u64, TopologyError> {
            Ok(0)
        }

        fn edges_between(
            &self,
            _: NodeId,
            _: NodeId,
            _: Direction,
            _: Option<RelTypeId>,
        ) -> Result<Stream<'_>, TopologyError> {
            Ok(Box::new(std::iter::empty()))
        }
    }

    /// Node 0 with leaves 1..=9, leaf 9 → node 10, and an isolated node 11; edge `i` reaches node
    /// `i`. The eighth leaf finds the state full (`from` and seven leaves), so node 0's stream
    /// doubles it.
    fn hub() -> Vec<Vec<(u64, u64)>> {
        let mut adj = vec![Vec::new(); 12];
        adj[0] = (1..=9).map(|leaf| (leaf, leaf)).collect();
        adj[9] = vec![(10, 10)];
        adj
    }

    type Ends = (Option<u64>, Option<u64>);

    /// Counts its pulls; each row binds slots 0 and 1 (`None` leaves the slot empty). Out of rows it
    /// ends, or fails if `fail`.
    struct Rows<'a> {
        rows: VecDeque<Ends>,
        pulls: &'a Cell<usize>,
        fail: bool,
    }

    impl<P: ProfileSink> Operator<P> for Rows<'_> {
        fn next(&mut self, frame: &mut Frame, _: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            self.pulls.set(self.pulls.get() + 1);
            let Some((from, to)) = self.rows.pop_front() else {
                return if self.fail {
                    Err(TraverseError::Dangling("input"))
                } else {
                    Ok(false)
                };
            };
            let cell =
                |end: Option<u64>| end.map_or(EvalCell::Empty, |n| EvalCell::NodeRef(NodeId(n)));
            frame.set_slot(0, cell(from));
            frame.set_slot(1, cell(to));
            Ok(true)
        }
    }

    /// `ShortestPath(0 → 1, path in 2, Outgoing, any type, max)` over `rows`, then `fail`.
    fn over<'t, T: Topology + ?Sized>(
        rows: &[Ends],
        pulls: &'t Cell<usize>,
        fail: bool,
        topo: &'t T,
        max: usize,
    ) -> ShortestPath<'t, CollectProfile, T> {
        let rows = rows.iter().copied().collect();
        let input = Box::new(Rows { rows, pulls, fail });
        ShortestPath::new(
            OpId(1),
            input,
            topo,
            0,
            1,
            2,
            Direction::Outgoing,
            None,
            max,
        )
    }

    fn nodes_at(frame: &Frame) -> Vec<u64> {
        let EvalCell::PathRef { nodes, .. } = frame.get(2) else {
            panic!("not a path: {:?}", frame.get(2));
        };
        nodes.iter().map(|n| n.0).collect()
    }

    /// A `Query` charge every governed case holds throughout, so "back at baseline" is not "back
    /// at zero".
    const BASE: usize = 100;

    /// A governor with `room` bytes beyond `BASE`, and the `BASE` reservation.
    fn governed(room: usize) -> (MemoryGovernor, Reservation) {
        let gov = MemoryGovernor::new(BASE + room);
        let held = gov.try_reserve(MemoryOwner::Query, BASE).expect("baseline");
        (gov, held)
    }

    /// After an error: the charge back at `BASE`, no open cursor, and the operator fused, without
    /// pulling its input again.
    fn assert_fused<T: Topology + ?Sized>(
        op: &mut ShortestPath<'_, CollectProfile, T>,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, CollectProfile>,
        pulls: &Cell<usize>,
    ) {
        let gov = ctx.governor;
        assert_eq!(
            (gov.in_use(), gov.in_use_by(MemoryOwner::Query)),
            (BASE, BASE)
        );
        assert_eq!(live_cursors(), 0, "streams dropped");
        assert_eq!(frame.trail_len(), 0, "a row's path unbound");
        let before = pulls.get();
        assert!(matches!(op.next(frame, ctx), Ok(false)), "fused");
        assert_eq!(pulls.get(), before, "input not pulled again");
    }

    #[test]
    fn the_charge_is_exact_mid_search_and_released_on_every_row() {
        let (gov, _held) = governed(1 << 20);
        let fake = Fake::new(hub(), &gov, Trip::Never);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let pulls = Cell::new(0);
        let rows = [
            (Some(0), Some(10)),
            (Some(0), Some(11)),
            (Some(0), Some(10)),
            (Some(0), Some(1)),
        ];
        let mut op = over(&rows, &pulls, false, &fake, 3);
        let mut frame = Frame::new(3, 8);
        // Node 0 is expanded at the first capacity and doubles it, so every later node is expanded
        // at the second; each stream opens with no other open.
        let small = (BASE + search_bytes(CAP0), 0);
        let big = (BASE + search_bytes(2 * CAP0), 0);
        let mut expected = vec![small];
        expected.extend([big; 9]);
        assert!(op.next(&mut frame, &ctx).expect("row 1"));
        assert_eq!(nodes_at(&frame), [0, 9, 10]);
        assert_eq!(*fake.seen.borrow(), expected);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), BASE);

        // Row 2 has no path (node 10 is expanded too); row 3 repeats row 1.
        assert!(op.next(&mut frame, &ctx).expect("row 3"));
        expected.push(small);
        expected.extend([big; 10]);
        expected.push(small);
        expected.extend([big; 9]);
        assert_eq!(*fake.seen.borrow(), expected);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), BASE);

        drop(op);
        let after = (live_cursors(), gov.in_use_by(MemoryOwner::Query));
        assert_eq!(
            (after, pulls.get()),
            ((0, BASE), 3),
            "dropped with a row left"
        );
    }

    #[test]
    fn a_refused_charge_is_a_resource_error_with_nothing_grown() {
        let (small, big) = (search_bytes(CAP0), search_bytes(2 * CAP0));
        // No room for the state, then room for it but not for its doubling inside node 0's stream.
        for (room, requested, calls) in [(small - 1, small, 0), (small, big - small, 1)] {
            let (gov, _held) = governed(room);
            let fake = Fake::new(hub(), &gov, Trip::Never);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let pulls = Cell::new(0);
            let mut op = over(&[(Some(0), Some(10))], &pulls, false, &fake, 3);
            let mut frame = Frame::new(3, 8);
            match op.next(&mut frame, &ctx) {
                Err(TraverseError::Resource(limit)) => assert_eq!(limit.requested, requested),
                other => panic!("{room}: {other:?}"),
            }
            assert_eq!(fake.calls(), calls, "{room}");
            assert_fused(&mut op, &mut frame, &ctx, &pulls);
        }

        // The doubled state fits exactly.
        let (gov, _held) = governed(big);
        let fake = Fake::new(hub(), &gov, Trip::Never);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let pulls = Cell::new(0);
        let mut op = over(&[(Some(0), Some(10))], &pulls, false, &fake, 3);
        let mut frame = Frame::new(3, 8);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert_eq!(nodes_at(&frame), [0, 9, 10]);
    }

    #[test]
    fn max_path_len_is_checked_on_the_first_poll() {
        let (gov, _held) = governed(1 << 20);
        let fake = Fake::new(vec![vec![(1, 1)], Vec::new()], &gov, Trip::Never);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = [(Some(0), Some(1))];
        let mut frame = Frame::new(3, 8);
        let pulls = Cell::new(0);
        let mut op = over(&rows, &pulls, false, &fake, 64);
        assert!(op.next(&mut frame, &ctx).expect("64 is accepted"));
        assert_eq!(nodes_at(&frame), [0, 1]);

        // 65 fails before the input is pulled, over an empty input too, and before control.
        let token = CancellationToken::new();
        token.cancel();
        let cancelled = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token);
        for (rows, ctx) in [(&rows[..], &ctx), (&[][..], &ctx), (&rows[..], &cancelled)] {
            let mut frame = Frame::new(3, 8);
            let pulls = Cell::new(0);
            let mut op = over(rows, &pulls, false, &fake, 65);
            let error = op.next(&mut frame, ctx);
            assert!(matches!(error, Err(TraverseError::Cap("max_path_len"))));
            assert_eq!(pulls.get(), 0, "input not pulled");
            assert_fused(&mut op, &mut frame, ctx, &pulls);
        }
        assert_eq!(fake.calls(), 1, "only the accepted row opened a stream");
    }

    #[test]
    fn control_is_checked_before_each_frontier_node() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let token = CancellationToken::new();
        token.cancel();
        let expired = Deadline::after(Duration::ZERO);
        let stopped = [
            (
                ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token),
                TraverseError::Cancelled,
            ),
            (
                ExecCtx::new(&profile, &gov, Caps::default()).with_deadline(expired),
                TraverseError::DeadlineExceeded,
            ),
        ];
        for (ctx, want) in &stopped {
            let fake = Fake::new(
                vec![vec![(1, 1)], vec![(2, 2)], Vec::new()],
                &gov,
                Trip::Never,
            );
            let pulls = Cell::new(0);
            let mut frame = Frame::new(3, 8);
            let rows = [(Some(0), Some(0)), (Some(0), Some(2))];
            let mut op = over(&rows, &pulls, false, &fake, 3);
            // The zero-hop row needs no search, so a stopped context still gets it.
            assert!(op.next(&mut frame, ctx).expect("zero-hop row"));
            assert_eq!(nodes_at(&frame), [0]);
            let error = op.next(&mut frame, ctx).expect_err("stopped");
            assert_eq!(error.to_string(), want.to_string());
            assert_eq!(fake.calls(), 0, "no stream opened");
            assert_fused(&mut op, &mut frame, ctx, &pulls);
        }

        // Node 1's open cancels; node 2, on the same level, is not expanded.
        let adj = vec![vec![(1, 1), (2, 2)], Vec::new(), vec![(3, 3)], Vec::new()];
        let fake = Fake::new(adj, &gov, Trip::Cancel(2));
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(fake.token.clone());
        let pulls = Cell::new(0);
        let mut frame = Frame::new(3, 8);
        let mut op = over(&[(Some(0), Some(3))], &pulls, false, &fake, 3);
        let error = op.next(&mut frame, &ctx);
        assert!(matches!(error, Err(TraverseError::Cancelled)));
        assert_eq!((fake.calls(), profile.work_for(OpId(1))), (2, 2));
        assert_fused(&mut op, &mut frame, &ctx, &pulls);
    }

    #[test]
    fn a_topology_error_or_a_panic_releases_the_search() {
        // A refused open at node 1, then an item error in node 0's stream after it doubled.
        for (trip, calls) in [(Trip::FailOpen(2), 2), (Trip::FailItem(1), 1)] {
            let (gov, _held) = governed(1 << 20);
            let fake = Fake::new(hub(), &gov, trip);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let pulls = Cell::new(0);
            let mut op = over(&[(Some(0), Some(10))], &pulls, false, &fake, 3);
            let mut frame = Frame::new(3, 8);
            let error = op.next(&mut frame, &ctx);
            assert!(matches!(error, Err(TraverseError::Topology(_))));
            assert_eq!(fake.calls(), calls);
            assert_fused(&mut op, &mut frame, &ctx, &pulls);
        }

        let (gov, _held) = governed(1 << 20);
        let fake = Fake::new(hub(), &gov, Trip::Panic(3));
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let pulls = Cell::new(0);
        let mut op = over(&[(Some(0), Some(10))], &pulls, false, &fake, 3);
        let mut frame = Frame::new(3, 8);
        let unwound = catch_unwind(AssertUnwindSafe(|| op.next(&mut frame, &ctx)));
        assert!(unwound.is_err(), "the panic propagates");
        let after = (gov.in_use_by(MemoryOwner::Query), live_cursors());
        assert_eq!((after, fake.calls()), ((BASE, 0), 3));
    }

    #[test]
    fn endpoint_and_input_errors_fuse() {
        let (gov, _held) = governed(1 << 20);
        let fake = Fake::new(vec![vec![(1, 1)], Vec::new()], &gov, Trip::Never);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        for (ends, slot) in [((None, Some(1)), 0), ((Some(0), None), 1)] {
            let pulls = Cell::new(0);
            let mut frame = Frame::new(3, 8);
            let mut op = over(&[ends], &pulls, false, &fake, 3);
            match op.next(&mut frame, &ctx) {
                Err(TraverseError::SlotNotNode(at)) => assert_eq!(at, slot),
                other => panic!("{other:?}"),
            }
            assert_fused(&mut op, &mut frame, &ctx, &pulls);
        }

        // An input error passes through, at once and after an emitted row.
        let rows: [&[Ends]; 2] = [&[], &[(Some(0), Some(1))]];
        for rows in rows {
            let pulls = Cell::new(0);
            let mut frame = Frame::new(3, 8);
            let mut op = over(rows, &pulls, true, &fake, 3);
            for _ in rows {
                assert!(op.next(&mut frame, &ctx).expect("row"));
                assert_eq!(frame.trail(), [EdgeId(1)], "bound while live");
            }
            let error = op.next(&mut frame, &ctx);
            assert!(matches!(error, Err(TraverseError::Dangling("input"))));
            assert_fused(&mut op, &mut frame, &ctx, &pulls);
        }
        assert_eq!(fake.calls(), 1, "only the emitted row searched");
    }

    /// Opens `inner`'s streams, then samples the `Query` charge, so a sample includes the storage
    /// cursor's own charge. Its streams are counted here and again by the operator.
    struct Sampled<'a> {
        inner: &'a Topo,
        gov: MemoryGovernor,
        seen: RefCell<Vec<usize>>,
    }

    impl Topology for Sampled<'_> {
        type Neighbors<'read>
            = Counted<<Topo as Topology>::Neighbors<'read>>
        where
            Self: 'read;

        fn neighbors(
            &self,
            n: NodeId,
            d: Direction,
            t: Option<RelTypeId>,
        ) -> Result<Self::Neighbors<'_>, TopologyError> {
            let stream = cursor::adjacent(self.inner, n, d, t)?;
            let sample = self.gov.in_use_by(MemoryOwner::Query);
            self.seen.borrow_mut().push(sample);
            Ok(stream)
        }

        fn degree(
            &self,
            _: NodeId,
            _: Direction,
            _: Option<RelTypeId>,
        ) -> Result<u64, TopologyError> {
            Ok(0)
        }

        fn edges_between(
            &self,
            from: NodeId,
            into: NodeId,
            d: Direction,
            t: Option<RelTypeId>,
        ) -> Result<Self::Neighbors<'_>, TopologyError> {
            cursor::connecting(self.inner, from, into, d, t)
        }
    }

    #[test]
    fn governed_backing_charges_the_search_and_its_cursor() {
        let (db, _, n, _) = graph("shortest-governed", 3, &[(0, 1), (1, 2)]);
        let snapshot = || db.handle().snapshot_read().expect("snapshot");
        let ends = [(Some(n[0].0), Some(n[2].0))];
        {
            let (gov, _held) = governed(1 << 20);
            let topo = StoreProductTopology::with_governor(snapshot(), gov.clone());
            let sampled = Sampled {
                inner: &topo,
                gov: gov.clone(),
                seen: RefCell::default(),
            };
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            // The storage cursor charges `Query` too; its charge is measured, not restated.
            let cursor = cursor::adjacent(&topo, n[0], Direction::Outgoing, None).expect("open");
            let cursor_charge = gov.in_use_by(MemoryOwner::Query) - BASE;
            drop(cursor);
            let pulls = Cell::new(0);
            let mut op = over(&ends, &pulls, false, &sampled, 3);
            let mut frame = Frame::new(3, 8);
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(nodes_at(&frame), [n[0].0, n[1].0, n[2].0]);
            // Three nodes never double the state, and one stream is open at each sample.
            let each = BASE + search_bytes(CAP0) + cursor_charge;
            assert_eq!(*sampled.seen.borrow(), [each, each], "a and b expanded");
            let after = (gov.in_use_by(MemoryOwner::Query), live_cursors());
            assert_eq!(after, (BASE, 0));
        }

        // Room for the search state but not for the storage cursor: refused at the open.
        let (gov, _held) = governed(search_bytes(CAP0));
        let topo = StoreProductTopology::with_governor(snapshot(), gov.clone());
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let pulls = Cell::new(0);
        let mut op = over(&ends, &pulls, false, &topo, 3);
        let mut frame = Frame::new(3, 8);
        let error = op.next(&mut frame, &ctx);
        assert!(
            matches!(error, Err(TraverseError::Topology(_))),
            "{error:?}"
        );
        assert_fused(&mut op, &mut frame, &ctx, &pulls);
    }
}
