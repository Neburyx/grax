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
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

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
        }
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
        ctx: &ExecCtx<'_, P>,
        from: NodeId,
        to: NodeId,
    ) -> Result<Option<Path>, TraverseError> {
        let mut search = Search::start(from, ctx.governor)?;
        while let Some((node, depth)) = search.queue.pop_front() {
            let stream = cursor::adjacent(self.topology, node, self.direction, self.rel_type)?;
            for rel in stream {
                let rel = rel?;
                ctx.profile().record_work(self.id, 1);
                if search.parents.contains_key(&rel.other) {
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
        loop {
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
                match self.search(ctx, from, to) {
                    Ok(path) => path,
                    Err(e) => return Err(self.fuse(e)),
                }
            };
            if let Some((nodes, edges)) = path {
                frame.set_slot(self.path_slot, EvalCell::PathRef { nodes, edges });
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::mem::size_of;

    use grax_core::{Direction, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId};
    use grax_storage::{Database, SnapshotRead};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::StoreProductTopology;

    use super::{search_bytes, Parent, Path, ShortestPath, CAP0};
    use crate::cell::EvalCell;
    use crate::cursor::{self, live_cursors};
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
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
            .map(|&(f, t)| {
                db.create_edge(ids[f], ids[t], RelTypeId(0), PropMap::new())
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

    /// Drives `ShortestPath(0 → 1, path in 2, Outgoing, any type, max)` over `pairs`, checking on
    /// every row the k+1 rule, both ends against the bound slots, no open cursor and the `Query`
    /// charge at its baseline. Returns the paths, then the operator's rows and work.
    fn drive(
        topo: &Topo,
        gov: &MemoryGovernor,
        pairs: &[(NodeId, NodeId)],
        max: usize,
    ) -> Result<(Vec<Path>, u64, u64), TraverseError> {
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, gov, Caps::default());
        let baseline = gov.in_use_by(MemoryOwner::Query);
        let input = Box::new(Pairs(pairs.iter().copied()));
        let mut op = ShortestPath::new(
            OpId(1),
            input,
            topo,
            0,
            1,
            2,
            Direction::Outgoing,
            None,
            max,
        );
        let mut frame = Frame::new(3, 8);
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
            assert_eq!(live_cursors(), 0, "no stream outlives its row");
            assert_eq!(
                gov.in_use_by(MemoryOwner::Query),
                baseline,
                "released per row"
            );
            paths.push((nodes.clone(), edges.clone()));
        }
        assert_eq!(live_cursors(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), baseline);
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
}
