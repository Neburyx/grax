//! Single-hop expansion.

use grax_core::{Direction, RelTypeId};
use grax_topology::{Share, Topology};

use crate::cell::EvalCell;
use crate::cursor::{self, Counted};
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator, Pace};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// For each input row, binds every relationship of the node in `from` (in `direction`, optionally
/// of one type) into `edge_slot` and its other end into `to`, in the topology's order. A
/// relationship its clause has already bound is examined but skipped (ADR-040, [`Expand::in_clause`]).
///
/// The neighbor stream opens lazily per input row and is dropped at its end; what it opened may
/// serve the next. After the input ends,
/// or after any error, the operator holds nothing and returns `Ok(false)` (crate rule R-F).
pub struct Expand<'t, P, T: Topology + ?Sized> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    topology: &'t T,
    from: usize,
    to: usize,
    edge_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    stream: Option<Counted<T::Neighbors<'t>>>,
    share: Share,
    pushed: bool,
    clause: u32,
    pace: Pace,
}

impl<'t, P, T: Topology + ?Sized> Expand<'t, P, T> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        topology: &'t T,
        from: usize,
        to: usize,
        edge_slot: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            topology,
            from,
            to,
            edge_slot,
            direction,
            rel_type,
            stream: None,
            share: Share::default(),
            pushed: false,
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
        self.stream = None;
        self.input = None;
        self.share = Share::default();
        error
    }
}

impl<P: ProfileSink, T: Topology + ?Sized> Operator<P> for Expand<'_, P, T> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        // Pop the previous row's edge before anything else moves, so the input (and any
        // `ScopeMark` above it) sees exactly the trail it left.
        if std::mem::take(&mut self.pushed) {
            frame.pop_edge();
        }
        loop {
            if self.input.is_some() {
                if let Err(e) = self.pace.turn(ctx) {
                    return Err(self.fuse(e));
                }
            }
            if let Some(stream) = self.stream.as_mut() {
                match stream.next() {
                    Some(Ok(rel)) => {
                        ctx.profile().record_work(self.id, 1);
                        if frame.edge_in_scope(rel.edge, self.clause) {
                            continue;
                        }
                        frame.set_slot(self.to, EvalCell::NodeRef(rel.other));
                        frame.set_slot(self.edge_slot, EvalCell::EdgeRef(rel.edge));
                        frame.push_edge(rel.edge, self.clause);
                        self.pushed = true;
                        ctx.profile().record_row(self.id);
                        return Ok(true);
                    }
                    Some(Err(e)) => return Err(self.fuse(e.into())),
                    None => self.stream = None,
                }
            }
            let Some(input) = self.input.as_mut() else {
                return Ok(false);
            };
            match input.next(frame, ctx) {
                Ok(true) => {}
                Ok(false) => {
                    self.input = None;
                    self.share = Share::default();
                    return Ok(false);
                }
                Err(e) => return Err(self.fuse(e)),
            }
            let opened = frame.node_at(self.from).and_then(|node| {
                let share = &mut self.share;
                cursor::adjacent_sharing(self.topology, share, node, self.direction, self.rel_type)
                    .map_err(TraverseError::from)
            });
            match opened {
                Ok(stream) => self.stream = Some(stream),
                Err(e) => return Err(self.fuse(e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use grax_core::{
        CancellationToken, Direction, EdgeId, EdgeRef, MemoryGovernor, MemoryOwner, NodeId,
        PropMap, RelTypeId,
    };
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::{Neighbors, StoreProductTopology, Topology, TopologyError, TopologyImpl};

    use super::Expand;
    use crate::cell::EvalCell;
    use crate::cursor::{self, live_cursors};
    use crate::eager::Eager;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator, SingleRow};
    use crate::frame::Frame;
    use crate::materialize::MaterializeResults;
    use crate::pipe::ScopeMark;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::NodesByIds;
    use crate::test_ops::Failing;

    type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;

    const T0: Option<RelTypeId> = Some(RelTypeId(0));

    fn temp_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve a temporary target");
        let authority = TemporaryCleanupAuthority::new(target);
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database")
    }

    fn nodes(db: &Database, n: usize) -> Vec<NodeId> {
        (0..n)
            .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"))
            .collect()
    }

    fn edge(db: &Database, from: NodeId, to: NodeId, ty: u32) -> EdgeId {
        db.create_edge(from, to, RelTypeId(ty), PropMap::new())
            .expect("edge")
    }

    fn seed<'t>(ids: Vec<NodeId>) -> Boxed<'t> {
        Box::new(NodesByIds::new(OpId(0), ids, 0))
    }

    /// `Expand` from slot `from` into `to` and `to + 1` (the edge).
    fn expand<'t, T: Topology + ?Sized>(
        id: u16,
        input: Boxed<'t>,
        topo: &'t T,
        from: usize,
        to: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
    ) -> Boxed<'t> {
        Box::new(Expand::new(
            OpId(id),
            input,
            topo,
            from,
            to,
            to + 1,
            direction,
            rel_type,
        ))
    }

    fn bound(frame: &Frame, to: usize) -> (NodeId, EdgeId) {
        match (frame.get(to), frame.get(to + 1)) {
            (EvalCell::NodeRef(n), EvalCell::EdgeRef(e)) => (*n, *e),
            other => panic!("not a bound expansion: {other:?}"),
        }
    }

    /// Drives `op` to the end, collecting `(to, edge)` per row; the frame is returned for trail
    /// checks.
    fn drive<P: ProfileSink>(
        op: &mut dyn Operator<P>,
        ctx: &ExecCtx<'_, P>,
        slots: usize,
        to: usize,
    ) -> (Vec<(NodeId, EdgeId)>, Frame) {
        let mut frame = Frame::new(slots, 8);
        let mut rows = Vec::new();
        while op.next(&mut frame, ctx).expect("pull") {
            rows.push(bound(&frame, to));
        }
        (rows, frame)
    }

    fn sorted(mut rows: Vec<(NodeId, EdgeId)>) -> Vec<(NodeId, EdgeId)> {
        rows.sort();
        rows
    }

    fn rows_and_work<T: Topology + ?Sized>(
        topo: &T,
        from: NodeId,
        direction: Direction,
        rel_type: Option<RelTypeId>,
    ) -> Vec<(NodeId, EdgeId)> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = expand(1, seed(vec![from]), topo, 0, 1, direction, rel_type);
        let (rows, frame) = drive(op.as_mut(), &ctx, 3, 1);
        let opener: Vec<_> = cursor::adjacent(topo, from, direction, rel_type)
            .expect("open")
            .map(|r| r.map(|r| (r.other, r.edge)).expect("item"))
            .collect();
        assert_eq!(
            rows, opener,
            "the topology's order, {direction:?} {rel_type:?}"
        );
        let n = rows.len() as u64;
        assert_eq!(
            (profile.rows_for(OpId(1)), profile.work_for(OpId(1))),
            (n, n)
        );
        assert_eq!(frame.trail_len(), 0);
        rows
    }

    #[test]
    fn expands_each_direction_and_type_in_topology_order() {
        let owned = temp_db("expand-dirs");
        let db = owned.handle();
        let [a, b, c] = nodes(db, 3)[..] else {
            panic!("three nodes")
        };
        let ab = edge(db, a, b, 0);
        let ac = edge(db, a, c, 1);
        let ca = edge(db, c, a, 0);
        let aa = edge(db, a, a, 0);
        let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));

        let out_all = sorted(vec![(b, ab), (c, ac), (a, aa)]);
        let out_t0 = sorted(vec![(b, ab), (a, aa)]);
        let inc = sorted(vec![(c, ca), (a, aa)]);
        let both_all = sorted(vec![(b, ab), (c, ac), (a, aa), (c, ca)]);
        let both_t0 = sorted(vec![(b, ab), (a, aa), (c, ca)]);
        let cases = [
            (Direction::Outgoing, None, &out_all),
            (Direction::Outgoing, T0, &out_t0),
            (Direction::Incoming, None, &inc),
            (Direction::Incoming, T0, &inc),
            (Direction::Both, None, &both_all),
            (Direction::Both, T0, &both_t0),
        ];
        for (direction, rel_type, expected) in cases {
            let rows = rows_and_work(&store, a, direction, rel_type);
            assert_eq!(
                &sorted(rows.clone()),
                expected,
                "{direction:?} {rel_type:?}"
            );
            assert_eq!(rows_and_work(&selector, a, direction, rel_type), rows);
            if direction == Direction::Both {
                assert_eq!(rows.last(), Some(&(c, ca)), "outgoing before incoming");
            }
        }
    }

    #[test]
    fn what_expansions_keep_between_sources_is_let_go_however_they_end() {
        let owned = temp_db("expand-shared");
        let db = owned.handle();
        let from = nodes(db, 4);
        let to = nodes(db, 2);
        for (i, a) in from.iter().enumerate() {
            edge(db, *a, to[i % 2], 0);
            edge(db, *a, to[(i + 1) % 2], 0);
        }
        let gov = MemoryGovernor::new(1 << 20);
        let topo =
            StoreProductTopology::with_governor(db.snapshot_read().expect("snapshot"), gov.clone());
        let held = || gov.in_use_by(MemoryOwner::Query);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let two = || {
            let first = expand(
                1,
                seed(from.clone()),
                &topo,
                0,
                1,
                Direction::Outgoing,
                None,
            );
            expand(2, first, &topo, 1, 3, Direction::Incoming, None)
        };

        // To the end; then left in the middle, as a LIMIT or a cancel leaves it.
        let (mut op, mut frame) = (two(), Frame::new(5, 8));
        let mut most = 0;
        while op.next(&mut frame, &ctx).expect("pull") {
            most = most.max(held());
        }
        assert_eq!(held(), 0, "the operator is still alive");
        // Each expansion: one cursor and the iterator it keeps.
        let one = 4096;
        assert!(most > 2 * one && most <= 4 * one, "{most}");
        let (mut op, mut frame) = (two(), Frame::new(5, 8));
        for _ in 0..6 {
            assert!(op.next(&mut frame, &ctx).expect("pull"));
        }
        assert!(held() > 0);
        drop(op);
        assert_eq!(held(), 0);

        // Cancelled between two rows, the operator still alive.
        let token = CancellationToken::new();
        let cancelled = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        // Enough sources for the operator to come to its own check.
        let input = seed(from.repeat(200));
        let mut op = expand(1, input, &topo, 0, 1, Direction::Outgoing, None);
        let mut frame = Frame::new(3, 8);
        assert!(op.next(&mut frame, &cancelled).expect("pull"));
        assert!(held() > 0);
        token.cancel();
        let stopped = loop {
            match op.next(&mut frame, &cancelled) {
                Ok(true) => {}
                other => break other,
            }
        };
        assert!(
            matches!(stopped, Err(TraverseError::Cancelled)),
            "{stopped:?}"
        );
        assert_eq!(held(), 0, "the operator is still alive");

        // An input that fails after its sources.
        let input = Box::new(Then(seed(from.clone()), Failing));
        let mut op = expand(1, input, &topo, 0, 1, Direction::Outgoing, None);
        let mut frame = Frame::new(3, 8);
        let failed = loop {
            match op.next(&mut frame, &ctx) {
                Ok(true) => {}
                other => break other,
            }
        };
        assert!(failed.is_err(), "{failed:?}");
        assert_eq!(held(), 0, "the operator is still alive");
    }

    /// The rows of one operator, then what the other answers.
    struct Then<'t>(Boxed<'t>, Failing);

    impl Operator<CollectProfile> for Then<'_> {
        fn next(
            &mut self,
            frame: &mut Frame,
            ctx: &ExecCtx<'_, CollectProfile>,
        ) -> Result<bool, TraverseError> {
            match self.0.next(frame, ctx)? {
                true => Ok(true),
                false => self.1.next(frame, ctx),
            }
        }
    }

    #[test]
    fn a_missing_from_node_yields_nothing() {
        let owned = temp_db("expand-missing");
        let db = owned.handle();
        let [a, b] = nodes(db, 2)[..] else {
            panic!("two nodes")
        };
        let ab = edge(db, a, b, 0);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let input = seed(vec![NodeId(999_999), a]);
        let mut op = expand(1, input, &topo, 0, 1, Direction::Outgoing, None);
        assert_eq!(drive(op.as_mut(), &ctx, 3, 1).0, [(b, ab)]);
    }

    #[test]
    fn two_hops_both_over_one_edge_yield_nothing() {
        let owned = temp_db("expand-unique");
        let db = owned.handle();
        let [a, b] = nodes(db, 2)[..] else {
            panic!("two nodes")
        };
        edge(db, a, b, 0);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let first = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Both, None);
        let mut second = expand(2, first, &topo, 1, 3, Direction::Both, None);
        let (rows, frame) = drive(second.as_mut(), &ctx, 5, 3);
        assert!(rows.is_empty(), "a—b—a must not reuse the one edge");
        assert_eq!(
            (profile.rows_for(OpId(1)), profile.work_for(OpId(1))),
            (1, 1)
        );
        assert_eq!(
            (profile.rows_for(OpId(2)), profile.work_for(OpId(2))),
            (0, 1),
            "the skipped edge is work without a row"
        );
        assert_eq!(frame.trail_len(), 0);
    }

    #[test]
    fn scope_mark_resets_uniqueness() {
        let owned = temp_db("expand-scope");
        let db = owned.handle();
        let [a, b, c] = nodes(db, 3)[..] else {
            panic!("three nodes")
        };
        edge(db, a, b, 0);
        edge(db, a, c, 0);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        for scoped in [true, false] {
            let profile = CollectProfile::new(4);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let mut first = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Outgoing, None);
            if scoped {
                first = Box::new(ScopeMark::new(OpId(3), first));
            }
            let mut second = expand(2, first, &topo, 0, 3, Direction::Outgoing, None);
            let (rows, frame) = drive(second.as_mut(), &ctx, 5, 3);
            let mut ys: Vec<NodeId> = rows.iter().map(|r| r.0).collect();
            ys.sort();
            let expected = if scoped { vec![b, b, c, c] } else { vec![b, c] };
            assert_eq!(ys, expected, "scoped: {scoped}");
            assert_eq!(frame.trail_len(), 0);
        }
    }

    #[test]
    fn another_clause_may_use_a_bound_relationship() {
        let owned = temp_db("expand-clause");
        let db = owned.handle();
        let [a, b] = nodes(db, 2)[..] else {
            panic!("two nodes")
        };
        edge(db, a, b, 0);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        for (clause, expected) in [(0, vec![]), (1, vec![b])] {
            let profile = CollectProfile::new(4);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let out = Direction::Outgoing;
            let first = expand(1, seed(vec![a]), &topo, 0, 1, out, None);
            let mut second =
                Expand::new(OpId(2), first, &topo, 0, 3, 4, out, None).in_clause(clause);
            let (rows, frame) = drive(&mut second, &ctx, 5, 3);
            let ys: Vec<NodeId> = rows.iter().map(|r| r.0).collect();
            assert_eq!(ys, expected, "clause {clause}");
            assert_eq!(frame.trail_len(), 0);
        }
    }

    #[test]
    fn through_eager_each_row_keeps_its_trail() {
        let owned = temp_db("expand-eager");
        let db = owned.handle();
        let [a, b, c] = nodes(db, 3)[..] else {
            panic!("three nodes")
        };
        for (from, to) in [(a, b), (b, c), (a, c), (c, b)] {
            edge(db, from, to, 0);
        }
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let first = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Outgoing, None);
        let second = expand(2, first, &topo, 1, 3, Direction::Outgoing, None);
        let mut eager = Eager::new(OpId(3), second);
        let mut frame = Frame::new(5, 8);
        let mut rows = 0;
        while eager.next(&mut frame, &ctx).expect("pull") {
            let (_, e1) = bound(&frame, 1);
            let (_, e2) = bound(&frame, 3);
            assert_eq!(frame.trail(), [e1, e2], "the trail its expansions left");
            rows += 1;
        }
        assert_eq!(rows, 2);
        assert_eq!(frame.trail_len(), 2, "Eager leaves the last row's trail");
    }

    #[test]
    fn counts_its_stream_only_while_live() {
        let owned = temp_db("expand-count");
        let db = owned.handle();
        let [a, b, c] = nodes(db, 3)[..] else {
            panic!("three nodes")
        };
        edge(db, a, b, 0);
        edge(db, a, c, 0);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 8);
        let mut op = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Outgoing, None);
        assert_eq!(live_cursors(), 0, "building opens nothing");
        for _ in 0..2 {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(live_cursors(), 1);
        }
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(live_cursors(), 0, "released at the end, before the drop");

        let mut op = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Outgoing, None);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert_eq!(live_cursors(), 1);
        drop(op);
        assert_eq!(live_cursors(), 0, "released on drop");
    }

    /// Wraps an input, recording `live_cursors()` at each pull.
    struct Sampling<'t> {
        input: Boxed<'t>,
        seen: std::rc::Rc<std::cell::RefCell<Vec<usize>>>,
    }

    impl Operator<CollectProfile> for Sampling<'_> {
        fn next(
            &mut self,
            frame: &mut Frame,
            ctx: &ExecCtx<'_, CollectProfile>,
        ) -> Result<bool, TraverseError> {
            self.seen.borrow_mut().push(live_cursors());
            self.input.next(frame, ctx)
        }
    }

    #[test]
    fn the_stream_is_dropped_before_the_next_input_pull() {
        let owned = temp_db("expand-pull");
        let db = owned.handle();
        let [a, b, c] = nodes(db, 3)[..] else {
            panic!("three nodes")
        };
        edge(db, a, c, 0);
        edge(db, b, c, 0);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let seen = std::rc::Rc::default();
        let input = Box::new(Sampling {
            input: seed(vec![a, b]),
            seen: std::rc::Rc::clone(&seen),
        });
        let mut op = expand(1, input, &topo, 0, 1, Direction::Outgoing, None);
        assert_eq!(drive(op.as_mut(), &ctx, 3, 1).0.len(), 2);
        assert_eq!(
            *seen.borrow(),
            [0, 0, 0],
            "no stream live at any input pull"
        );
    }

    /// Fails to open for `fail_open`; any other node yields one relationship, then an error.
    struct Fake {
        fail_open: NodeId,
    }

    impl Topology for Fake {
        type Neighbors<'read> = Neighbors<'read>;

        fn neighbors(
            &self,
            n: NodeId,
            _d: Direction,
            _t: Option<RelTypeId>,
        ) -> Result<Neighbors<'_>, TopologyError> {
            if n == self.fail_open {
                return Err(TopologyError::MissingNode(n));
            }
            let rel = EdgeRef {
                edge: EdgeId(7),
                other: n,
                ty: RelTypeId(0),
                dir: Direction::Outgoing,
            };
            Ok(Neighbors::owned(vec![
                Ok(rel),
                Err(TopologyError::MissingNode(n)),
            ]))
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
        ) -> Result<Neighbors<'_>, TopologyError> {
            Ok(Neighbors::owned(Vec::new()))
        }
    }

    #[test]
    fn a_topology_error_surfaces_releases_and_fuses() {
        let fake = Fake {
            fail_open: NodeId(2),
        };
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 8);

        let input = seed(vec![NodeId(1), NodeId(1)]);
        let mut op = expand(1, input, &fake, 0, 1, Direction::Outgoing, None);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        assert_eq!((live_cursors(), frame.trail_len()), (1, 1));
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Topology(TopologyError::MissingNode(NodeId(
                1
            ))))
        ));
        assert_eq!((live_cursors(), frame.trail_len()), (0, 0));
        assert!(
            matches!(op.next(&mut frame, &ctx), Ok(false)),
            "fused, input left"
        );

        let mut op = expand(
            1,
            seed(vec![NodeId(2), NodeId(1)]),
            &fake,
            0,
            1,
            Direction::Both,
            None,
        );
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Topology(TopologyError::MissingNode(NodeId(
                2
            ))))
        ));
        assert_eq!(live_cursors(), 0);
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
    }

    #[test]
    fn input_and_slot_errors_fuse() {
        let fake = Fake {
            fail_open: NodeId(0),
        };
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 8);

        let mut op = expand(1, Box::new(Failing), &fake, 0, 1, Direction::Outgoing, None);
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Dangling("test"))
        ));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));

        let single = Box::new(SingleRow::new(OpId(0)));
        let mut op = expand(1, single, &fake, 0, 1, Direction::Outgoing, None);
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::SlotNotNode(0))
        ));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
    }

    #[test]
    fn a_downstream_cap_leaves_a_partial_profile() {
        let owned = temp_db("expand-cap");
        let db = owned.handle();
        let [a, b, c] = nodes(db, 3)[..] else {
            panic!("three nodes")
        };
        edge(db, a, b, 0);
        edge(db, a, c, 0);
        let view = db.snapshot_read().expect("snapshot");
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let caps = Caps {
            max_rows: 1,
            ..Caps::default()
        };
        let ctx = ExecCtx::new(&profile, &gov, caps);
        let op = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Outgoing, None);
        let mat = MaterializeResults::from_product(
            OpId(2),
            op,
            &view,
            db.database_id(),
            vec![1],
            Frame::new(3, 8),
        );
        assert!(matches!(
            mat.into_batch(&ctx),
            Err(TraverseError::Cap("max_rows"))
        ));
        assert!(
            profile.rows_for(OpId(1)) > 0,
            "rows before the cap are kept"
        );
        assert_eq!(live_cursors(), 0);
    }
}
