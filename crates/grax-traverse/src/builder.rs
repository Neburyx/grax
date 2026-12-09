//! The fluent plan builder: [`Plan`] builds, one step per method, the operator tree a caller would
//! otherwise assemble by hand, over any [`PlanTopology`], and ends it in [`MaterializeResults`].
//!
//! A `Plan` only composes operators. It opens no cursor, buffers nothing and checks no control:
//! the operators and the terminal it builds do all of that, exactly as when built by hand.

use grax_core::{DatabaseId, Direction, NodeId, RelTypeId};
use grax_storage::{QueryReadProduct, SnapshotRead};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};

use crate::exec::{OpId, Operator};
use crate::frame::Frame;
use crate::into::{ExpandInto, IntoTarget};
use crate::materialize::MaterializeResults;
use crate::ops::Expand;
use crate::pipe::{Filter, Limit, Predicate};
use crate::profile::ProfileSink;
use crate::scan::NodesByIds;
use crate::shortestpath::ShortestPath;
use crate::varlen::{VarLengthExpand, VarTarget};

/// A topology a [`Plan`] runs over: one that also names the read product its terminal hydrates
/// rows through.
pub trait PlanTopology: Topology {
    /// The read product behind the topology.
    type Read: QueryReadProduct;

    /// The read product [`Plan::materialize`] hydrates through.
    fn query_read(&self) -> &Self::Read;
}

impl<R: QueryReadProduct> PlanTopology for StoreProductTopology<R> {
    type Read = R;

    fn query_read(&self) -> &R {
        self.read()
    }
}

impl<R: QueryReadProduct> PlanTopology for TopologyImpl<R> {
    type Read = R;

    fn query_read(&self) -> &R {
        self.read()
    }
}

/// A fluent operator tree over `T`, seeded by [`Plan::from_ids`] and ended by
/// [`Plan::materialize`].
///
/// Operator ids are dense from `OpId(0)` in build order: the seed is `OpId(0)`, each step takes the
/// next id and `materialize` takes the last, so a `CollectProfile` sized to the operator count sees
/// every operator.
///
/// `T` defaults to the snapshot store topology the compiled path uses, and may be unsized. The
/// facade builds over `TopologyImpl<SnapshotRead>` inside a closure bounded by
/// `for<'e> FnOnce(Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>) -> Plan<'e, ..>`, so a plan
/// never outlives the topology it borrows.
pub struct Plan<'t, P, T: PlanTopology + ?Sized = StoreProductTopology<SnapshotRead>> {
    topology: &'t T,
    root: Box<dyn Operator<P> + 't>,
    next: u16,
}

impl<'t, P: ProfileSink + 't, T: PlanTopology + ?Sized> Plan<'t, P, T> {
    /// Seeds the plan with `ids`, bound into `slot` in the given order ([`NodesByIds`]).
    pub fn from_ids(topology: &'t T, ids: Vec<NodeId>, slot: usize) -> Self {
        Self {
            topology,
            root: Box::new(NodesByIds::new(OpId(0), ids, slot)),
            next: 1,
        }
    }

    /// The id of the operator being added.
    ///
    /// # Panics
    ///
    /// Past 65,535 operators, which no plan reaches.
    fn next_id(&mut self) -> OpId {
        let id = OpId(self.next);
        self.next = self
            .next
            .checked_add(1)
            .expect("a plan has at most 65,535 operators");
        id
    }

    /// Binds each relationship of the node in `from` into `edge`, and its other end into `to`
    /// ([`Expand`]).
    pub fn expand(
        mut self,
        from: usize,
        to: usize,
        edge: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
    ) -> Self {
        let id = self.next_id();
        self.root = Box::new(Expand::new(
            id,
            self.root,
            self.topology,
            from,
            to,
            edge,
            direction,
            rel_type,
        ));
        self
    }

    /// Binds into `edge` each relationship joining the node in `from` to `target`
    /// ([`ExpandInto`]).
    pub fn expand_into(
        mut self,
        from: usize,
        edge: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        target: IntoTarget,
    ) -> Self {
        let id = self.next_id();
        self.root = Box::new(ExpandInto::new(
            id,
            self.root,
            self.topology,
            from,
            edge,
            direction,
            rel_type,
            target,
        ));
        self
    }

    /// Binds each path of `min..=max` relationships from the node in `from` whose end `target`
    /// accepts: the end into `to` and the path into `path` ([`VarLengthExpand`]).
    #[allow(clippy::too_many_arguments)]
    pub fn var_expand(
        mut self,
        from: usize,
        to: usize,
        path: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        min: usize,
        max: usize,
        target: VarTarget,
    ) -> Self {
        let id = self.next_id();
        self.root = Box::new(VarLengthExpand::new(
            id,
            self.root,
            self.topology,
            from,
            to,
            path,
            direction,
            rel_type,
            min,
            max,
            target,
        ));
        self
    }

    /// Binds into `path` one shortest path of at most `max` relationships from the node in `from`
    /// to the node in `to`; a row with no such path is dropped ([`ShortestPath`]).
    ///
    /// No caller predates this method, so its argument order is a new design: that of
    /// [`Plan::var_expand`] without `min` and the target, which is also [`ShortestPath::new`]'s.
    pub fn shortest_path(
        mut self,
        from: usize,
        to: usize,
        path: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        max: usize,
    ) -> Self {
        let id = self.next_id();
        self.root = Box::new(ShortestPath::new(
            id,
            self.root,
            self.topology,
            from,
            to,
            path,
            direction,
            rel_type,
            max,
        ));
        self
    }

    /// Keeps the rows `pred` accepts ([`Filter`]).
    pub fn filter(mut self, pred: Predicate<'t>) -> Self {
        let id = self.next_id();
        self.root = Box::new(Filter::new(id, self.root, pred));
        self
    }

    /// Passes at most `n` rows ([`Limit`]).
    pub fn limit(mut self, n: u64) -> Self {
        let id = self.next_id();
        self.root = Box::new(Limit::new(id, self.root, n));
        self
    }

    /// Ends the plan in its terminal, which hydrates the `outputs` slots of `frame` through the
    /// topology's read product.
    pub fn materialize(
        mut self,
        db: DatabaseId,
        outputs: Vec<usize>,
        frame: Frame,
    ) -> MaterializeResults<'t, P, T::Read> {
        let id = self.next_id();
        MaterializeResults::from_product(
            id,
            self.root,
            self.topology.query_read(),
            db,
            outputs,
            frame,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use grax_core::{
        DatabaseId, Direction, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, ResultCell,
        Value,
    };
    use grax_storage::{QueryReadProduct, SnapshotRead, WriteLimits};
    use grax_testkit::TemporaryCleanupAuthority;
    use grax_topology::{StoreProductTopology, TopologyImpl};

    use super::{Plan, PlanTopology};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::into::{BoundSet, ExpandInto, IntoTarget};
    use crate::materialize::MaterializeResults;
    use crate::ops::Expand;
    use crate::pipe::{Filter, Limit, Predicate};
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::NodesByIds;
    use crate::shortestpath::ShortestPath;
    use crate::test_ops::{assert_panicked_with, fresh, Owned};
    use crate::varlen::{VarLengthExpand, VarTarget};

    type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;
    type Rows = Result<Vec<Vec<ResultCell>>, TraverseError>;
    type PredFn = fn() -> Predicate<'static>;

    /// Four nodes `a`, `b`, `c`, `d`, each with its index as property 0, and five edges of two
    /// types: `a -0-> b`, `a -1-> c`, `b -0-> c`, `c -0-> a`, `d -1-> a`.
    struct Fixture {
        _authority: TemporaryCleanupAuthority,
        owned: Owned,
        nodes: [NodeId; 4],
        db: DatabaseId,
    }

    fn fixture(tag: &str) -> Fixture {
        let (authority, owned) = fresh(tag, WriteLimits::default());
        let db = owned.handle();
        let nodes: [NodeId; 4] = std::array::from_fn(|i| {
            let props = PropMap::from([(PropKeyId(0), Value::Int(i as i64))]);
            db.create_node(Vec::new(), props).expect("node")
        });
        let [a, b, c, d] = nodes;
        for (from, to, ty) in [(a, b, 0), (a, c, 1), (b, c, 0), (c, a, 0), (d, a, 1)] {
            db.create_edge(from, to, RelTypeId(ty), PropMap::new())
                .expect("edge");
        }
        let db = db.database_id();
        Fixture {
            _authority: authority,
            owned,
            nodes,
            db,
        }
    }

    fn snapshot(fx: &Fixture) -> SnapshotRead {
        fx.owned.handle().snapshot_read().expect("snapshot")
    }

    fn run<P: ProfileSink, R: QueryReadProduct>(
        mat: MaterializeResults<'_, P, R>,
        ctx: &ExecCtx<'_, P>,
    ) -> Rows {
        mat.into_batch(ctx).map(|batch| batch.into_rows())
    }

    /// Equal Debug text is equal rows, cell for cell (`ResultCell` has no `PartialEq`).
    fn same(got: &Rows, want: &Rows) {
        assert_eq!(format!("{got:?}"), format!("{want:?}"));
    }

    /// Each row's node id in column `i`.
    fn column(rows: &Rows, i: usize) -> Vec<NodeId> {
        let node = |row: &Vec<ResultCell>| match &row[i] {
            ResultCell::Node(n) => n.id,
            other => panic!("not a node: {other:?}"),
        };
        rows.as_ref().expect("rows").iter().map(node).collect()
    }

    /// Five pulls of `op` over a one-slot frame, each as its result and slot 0.
    fn trace<P: ProfileSink>(op: &mut dyn Operator<P>, ctx: &ExecCtx<'_, P>) -> Vec<String> {
        let mut frame = Frame::new(1, 0);
        (0..5)
            .map(|_| format!("{:?} {:?}", op.next(&mut frame, ctx), frame.get(0)))
            .collect()
    }

    /// Rows and work for `OpId(0)..OpId(n)`.
    fn profiled(profile: &CollectProfile, n: u16) -> Vec<(u64, u64)> {
        let at = |i| (profile.rows_for(OpId(i)), profile.work_for(OpId(i)));
        (0..n).map(at).collect()
    }

    /// By hand, with dense ids: the seed into slot 0, `Expand` from 0 into 1 over edge slot 2, an
    /// optional `Filter` and `Limit`, and the terminal over slots 0, 1 and 2.
    fn hand<'t, T: PlanTopology + ?Sized>(
        topo: &'t T,
        fx: &Fixture,
        seeds: Vec<NodeId>,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        steps: (Option<Predicate<'t>>, Option<u64>),
    ) -> MaterializeResults<'t, CollectProfile, T::Read> {
        let seed: Boxed<'t> = Box::new(NodesByIds::new(OpId(0), seeds, 0));
        let expand = Expand::new(OpId(1), seed, topo, 0, 1, 2, direction, rel_type);
        let mut root: Boxed<'t> = Box::new(expand);
        let mut next = 2;
        if let Some(pred) = steps.0 {
            root = Box::new(Filter::new(OpId(next), root, pred));
            next += 1;
        }
        if let Some(n) = steps.1 {
            root = Box::new(Limit::new(OpId(next), root, n));
            next += 1;
        }
        let read = topo.query_read();
        let frame = Frame::new(3, 8);
        MaterializeResults::from_product(OpId(next), root, read, fx.db, vec![0, 1, 2], frame)
    }

    fn keep(all: bool) -> Predicate<'static> {
        Box::new(move |_| Ok(all))
    }

    fn failing() -> Predicate<'static> {
        Box::new(|_| Err(TraverseError::Dangling("pred")))
    }

    /// Keeps the rows whose slot 1 is not `node`.
    fn not_to(node: NodeId) -> Predicate<'static> {
        Box::new(move |frame| Ok(!matches!(frame.get(1), EvalCell::NodeRef(n) if *n == node)))
    }

    /// The hand-built seed: `ids` into slot 0 as `OpId(0)`.
    fn seed<'t>(ids: Vec<NodeId>) -> Boxed<'t> {
        Box::new(NodesByIds::new(OpId(0), ids, 0))
    }

    /// Each row's path nodes in column `i`.
    fn paths(rows: &Rows, i: usize) -> Vec<Vec<NodeId>> {
        let path = |row: &Vec<ResultCell>| match &row[i] {
            ResultCell::Path(p) => p.nodes.clone(),
            other => panic!("not a path: {other:?}"),
        };
        rows.as_ref().expect("rows").iter().map(path).collect()
    }

    /// Materializes `plan` and `tree` (the same operators by hand, ids `0..ops`) over every slot
    /// of a `slots`-slot frame; asserts equal rows, equal per-id profiles and a released governor,
    /// and returns the plan's rows.
    fn against<'t, T: PlanTopology + ?Sized>(
        fx: &Fixture,
        topo: &'t T,
        plan: Plan<'t, CollectProfile, T>,
        tree: Boxed<'t>,
        (ops, slots): (u16, usize),
    ) -> Rows {
        let gov = MemoryGovernor::new(1 << 20);
        let outputs: Vec<usize> = (0..slots).collect();
        let n = ops + 1;
        let plan_profile = CollectProfile::new(n.into());
        let ctx = ExecCtx::new(&plan_profile, &gov, Caps::default());
        let frame = Frame::new(slots, 8);
        let got = run(plan.materialize(fx.db, outputs.clone(), frame), &ctx);
        let hand_profile = CollectProfile::new(n.into());
        let ctx = ExecCtx::new(&hand_profile, &gov, Caps::default());
        let (read, frame) = (topo.query_read(), Frame::new(slots, 8));
        let tree = MaterializeResults::from_product(OpId(ops), tree, read, fx.db, outputs, frame);
        same(&got, &run(tree, &ctx));
        assert_eq!(profiled(&plan_profile, n), profiled(&hand_profile, n));
        assert_eq!(gov.in_use(), 0);
        got
    }

    #[test]
    fn from_ids_seeds_in_id_order_into_its_slot() {
        let fx = fixture("plan-seeds");
        let [a, b, c, _] = fx.nodes;
        let topo = StoreProductTopology::new(snapshot(&fx));
        let gov = MemoryGovernor::new(1 << 20);
        for seeds in [vec![c, a, b], Vec::new()] {
            let profile = CollectProfile::new(3);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let plan = Plan::from_ids(&topo, seeds.clone(), 1);
            let rows = run(plan.materialize(fx.db, vec![1], Frame::new(2, 0)), &ctx);
            assert_eq!(column(&rows, 0), seeds);
            let n = seeds.len() as u64;
            assert_eq!(
                profiled(&profile, 3),
                [(n, 0), (n, n), (0, 0)],
                "the seed is OpId(0) and the terminal OpId(1)"
            );
            assert_eq!(gov.in_use(), 0);
        }
    }

    /// `from_ids → expand → materialize` equals the hand-built tree over `topo`, for each
    /// direction and type, with the expected far ends.
    fn expand_parity<T: PlanTopology + ?Sized>(topo: &T, fx: &Fixture) {
        let [a, b, c, d] = fx.nodes;
        let gov = MemoryGovernor::new(1 << 20);
        let cases = [
            (Direction::Outgoing, Some(RelTypeId(0)), vec![b, c]),
            (Direction::Outgoing, None, vec![b, c, c]),
            (Direction::Incoming, Some(RelTypeId(1)), vec![d]),
            (Direction::Both, Some(RelTypeId(0)), vec![a, b, c, c]),
        ];
        for (direction, rel_type, mut want) in cases {
            let profile = CollectProfile::new(0);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let plan = Plan::from_ids(topo, vec![a, b], 0)
                .expand(0, 1, 2, direction, rel_type)
                .materialize(fx.db, vec![0, 1, 2], Frame::new(3, 8));
            let got = run(plan, &ctx);
            let tree = hand(topo, fx, vec![a, b], direction, rel_type, (None, None));
            same(&got, &run(tree, &ctx));
            let mut far = column(&got, 1);
            far.sort();
            want.sort();
            assert_eq!(far, want, "{direction:?} {rel_type:?}");
            let edges = got.expect("rows");
            assert!(edges.iter().all(|r| matches!(r[2], ResultCell::Edge(_))));
        }
    }

    #[test]
    fn expand_equals_the_hand_built_tree_over_the_store() {
        let fx = fixture("plan-expand-store");
        expand_parity(&StoreProductTopology::new(snapshot(&fx)), &fx);
    }

    #[test]
    fn expand_equals_the_hand_built_tree_over_the_selector() {
        let fx = fixture("plan-expand-selector");
        let selector: TopologyImpl<SnapshotRead> = TopologyImpl::store(snapshot(&fx));
        expand_parity(&selector, &fx);
    }

    #[test]
    fn expand_filter_limit_equals_the_hand_built_tree() {
        let fx = fixture("plan-chain");
        let [a, b, c, _] = fx.nodes;
        let topo = StoreProductTopology::new(snapshot(&fx));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(0);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        for limit in [1, 2, 9] {
            let plan = Plan::from_ids(&topo, vec![a, b, c], 0)
                .expand(0, 1, 2, Direction::Outgoing, None)
                .filter(not_to(a))
                .limit(limit)
                .materialize(fx.db, vec![0, 1, 2], Frame::new(3, 8));
            let got = run(plan, &ctx);
            let steps = (Some(not_to(a)), Some(limit));
            let seeds = vec![a, b, c];
            let tree = hand(&topo, &fx, seeds, Direction::Outgoing, None, steps);
            same(&got, &run(tree, &ctx));
            let want = [a, a, b];
            assert_eq!(
                column(&got, 0),
                want[..limit.min(3) as usize],
                "limit {limit}"
            );
            assert!(!column(&got, 1).contains(&a), "the filter ran");
        }
    }

    #[test]
    fn filter_matches_the_operator_on_keep_all_keep_none_and_error() {
        let fx = fixture("plan-filter");
        let topo = StoreProductTopology::new(snapshot(&fx));
        let gov = MemoryGovernor::new(1 << 20);
        let preds: [(PredFn, &str); 3] = [
            (|| keep(true), "Ok(true)"),
            (|| keep(false), "Ok(false)"),
            (failing, "Err(Dangling(\"pred\"))"),
        ];
        for (pred, first) in preds {
            let plan_profile = CollectProfile::new(3);
            let ctx = ExecCtx::new(&plan_profile, &gov, Caps::default());
            let mut plan = Plan::from_ids(&topo, fx.nodes[..3].to_vec(), 0).filter(pred());
            let got = trace(plan.root.as_mut(), &ctx);
            let hand_profile = CollectProfile::new(3);
            let ctx = ExecCtx::new(&hand_profile, &gov, Caps::default());
            let seed: Boxed<'_> = Box::new(NodesByIds::new(OpId(0), fx.nodes[..3].to_vec(), 0));
            let mut op = Filter::new(OpId(1), seed, pred());
            assert_eq!(got, trace(&mut op, &ctx));
            assert!(got[0].starts_with(first), "{got:?}");
            assert_eq!(profiled(&plan_profile, 3), profiled(&hand_profile, 3));
        }
    }

    #[test]
    fn limit_matches_the_operator_at_zero_under_and_over() {
        let fx = fixture("plan-limit");
        let topo = StoreProductTopology::new(snapshot(&fx));
        let gov = MemoryGovernor::new(1 << 20);
        for (n, rows) in [(0, 0), (2, 2), (5, 3)] {
            let plan_profile = CollectProfile::new(3);
            let ctx = ExecCtx::new(&plan_profile, &gov, Caps::default());
            let mut plan = Plan::from_ids(&topo, fx.nodes[..3].to_vec(), 0).limit(n);
            let got = trace(plan.root.as_mut(), &ctx);
            let hand_profile = CollectProfile::new(3);
            let ctx = ExecCtx::new(&hand_profile, &gov, Caps::default());
            let seed: Boxed<'_> = Box::new(NodesByIds::new(OpId(0), fx.nodes[..3].to_vec(), 0));
            let mut op = Limit::new(OpId(1), seed, n);
            assert_eq!(got, trace(&mut op, &ctx));
            let yielded = got.iter().filter(|p| p.starts_with("Ok(true)")).count();
            assert_eq!(yielded, rows, "limit {n}");
            assert_eq!(profiled(&plan_profile, 3), profiled(&hand_profile, 3));
        }
    }

    #[test]
    fn op_ids_are_dense_in_build_order() {
        let fx = fixture("plan-ids");
        let [a, b, c, _] = fx.nodes;
        let topo = StoreProductTopology::new(snapshot(&fx));
        let gov = MemoryGovernor::new(1 << 20);
        let plan_profile = CollectProfile::new(6);
        let ctx = ExecCtx::new(&plan_profile, &gov, Caps::default());
        let plan = Plan::from_ids(&topo, vec![a, b, c], 0)
            .expand(0, 1, 2, Direction::Outgoing, None)
            .filter(not_to(a))
            .limit(2)
            .materialize(fx.db, vec![0, 1, 2], Frame::new(3, 8));
        run(plan, &ctx).expect("rows");
        let hand_profile = CollectProfile::new(6);
        let ctx = ExecCtx::new(&hand_profile, &gov, Caps::default());
        let steps = (Some(not_to(a)), Some(2));
        let tree = hand(&topo, &fx, vec![a, b, c], Direction::Outgoing, None, steps);
        run(tree, &ctx).expect("rows");
        let want = [(1, 0), (2, 2), (2, 2), (2, 0), (2, 6), (0, 0)];
        assert_eq!(profiled(&plan_profile, 6), want);
        assert_eq!(profiled(&hand_profile, 6), want);
    }

    /// `expand_into` against `ExpandInto` over `topo`, onto the bound seed and onto a set, with
    /// and without the type filter.
    fn expand_into_parity<T: PlanTopology + ?Sized>(topo: &T, fx: &Fixture) {
        let [a, b, c, d] = fx.nodes;
        let out = Direction::Outgoing;
        let zero = Some(RelTypeId(0));
        // From each far end back onto the seed: `c -0-> a`, and `a -1-> c` without the filter.
        for (rel_type, want) in [(zero, vec![c]), (None, vec![c, a])] {
            let plan = Plan::from_ids(topo, vec![a, b, c], 0)
                .expand(0, 1, 2, out, None)
                .expand_into(1, 3, out, rel_type, IntoTarget::Node(0));
            let expand = Expand::new(OpId(1), seed(vec![a, b, c]), topo, 0, 1, 2, out, None);
            let target = IntoTarget::Node(0);
            let tree =
                ExpandInto::new(OpId(2), Box::new(expand), topo, 1, 3, out, rel_type, target);
            let got = against(fx, topo, plan, Box::new(tree), (3, 4));
            assert_eq!(column(&got, 1), want, "node {rel_type:?}");
        }
        let sets = MemoryGovernor::new(1 << 20);
        let set = || IntoTarget::Set {
            set: BoundSet::build(vec![a, c], &sets).expect("set"),
            to_slot: 1,
        };
        for (rel_type, want) in [(zero, vec![c, a]), (None, vec![c, c, a, a])] {
            let seeds = vec![a, b, c, d];
            let plan =
                Plan::from_ids(topo, seeds.clone(), 0).expand_into(0, 2, out, rel_type, set());
            let tree = ExpandInto::new(OpId(1), seed(seeds), topo, 0, 2, out, rel_type, set());
            let got = against(fx, topo, plan, Box::new(tree), (2, 3));
            assert_eq!(column(&got, 1), want, "set {rel_type:?}");
        }
        assert_eq!(sets.in_use(), 0);
    }

    #[test]
    fn expand_into_matches_the_operator_on_node_and_set_targets() {
        let fx = fixture("plan-expand-into");
        expand_into_parity(&StoreProductTopology::new(snapshot(&fx)), &fx);
        expand_into_parity(&TopologyImpl::store(snapshot(&fx)), &fx);
    }

    /// `var_expand` against `VarLengthExpand` over `topo`, from `a` around the type-0 cycle
    /// `a → b → c → a`, on each target and bound.
    fn var_expand_parity<T: PlanTopology + ?Sized>(topo: &T, fx: &Fixture) {
        let [a, b, c, _] = fx.nodes;
        let out = Direction::Outgoing;
        let zero = Some(RelTypeId(0));
        let sets = MemoryGovernor::new(1 << 20);
        let any = || VarTarget::Any;
        let set = || VarTarget::Set(BoundSet::build(vec![a, b], &sets).expect("set"));
        type Case<'a> = (
            Option<RelTypeId>,
            usize,
            usize,
            &'a dyn Fn() -> VarTarget,
            Vec<NodeId>,
        );
        let cases: [Case; 6] = [
            (zero, 1, 3, &any, vec![b, c, a]),
            (zero, 1, 3, &|| VarTarget::Node(0), vec![a]),
            (zero, 1, 3, &set, vec![b, a]),
            (zero, 2, 3, &any, vec![c, a]),
            (zero, 0, 1, &any, vec![a, b]),
            (None, 1, 2, &any, vec![b, c, c, a]),
        ];
        for (ty, min, max, target, mut want) in cases {
            let plan = Plan::from_ids(topo, vec![a], 0);
            let plan = plan.var_expand(0, 1, 2, out, ty, min, max, target());
            let input = seed(vec![a]);
            let tree =
                VarLengthExpand::new(OpId(1), input, topo, 0, 1, 2, out, ty, min, max, target());
            let got = against(fx, topo, plan, Box::new(tree), (2, 3));
            let mut ends = column(&got, 1);
            let last: Vec<NodeId> = paths(&got, 2).iter().map(|p| p[p.len() - 1]).collect();
            assert_eq!(last, ends, "each path ends at its end node");
            ends.sort();
            want.sort();
            assert_eq!(ends, want, "{ty:?} {min}..={max}");
        }
        assert_eq!(sets.in_use(), 0);
    }

    #[test]
    fn var_expand_matches_the_operator_on_every_target_and_bound() {
        let fx = fixture("plan-var-expand");
        var_expand_parity(&StoreProductTopology::new(snapshot(&fx)), &fx);
        var_expand_parity(&TopologyImpl::store(snapshot(&fx)), &fx);
    }

    /// `shortest_path` against `ShortestPath` over `topo`, from each neighbour of `a` back to `a`,
    /// never along the relationship the row came by.
    fn shortest_path_parity<T: PlanTopology + ?Sized>(topo: &T, fx: &Fixture) {
        let [a, b, c, _] = fx.nodes;
        let (both, out) = (Direction::Both, Direction::Outgoing);
        let found = vec![vec![b, c, a], vec![c, a]];
        let cases = [
            (Some(RelTypeId(0)), 3, found.clone()),
            (Some(RelTypeId(0)), 1, vec![vec![c, a]]),
            (Some(RelTypeId(1)), 3, Vec::new()),
            (None, 3, found),
        ];
        for (rel_type, max, mut want) in cases {
            let plan = Plan::from_ids(topo, vec![a], 0)
                .expand(0, 1, 2, both, None)
                .shortest_path(1, 0, 3, out, rel_type, max);
            let expand = Expand::new(OpId(1), seed(vec![a]), topo, 0, 1, 2, both, None);
            let input = Box::new(expand);
            let tree = ShortestPath::new(OpId(2), input, topo, 1, 0, 3, out, rel_type, max);
            let got = against(fx, topo, plan, Box::new(tree), (3, 4));
            let mut found = paths(&got, 3);
            found.sort();
            want.sort();
            assert_eq!(found, want, "{rel_type:?} max {max}");
        }
    }

    #[test]
    fn shortest_path_matches_the_operator_found_or_not() {
        let fx = fixture("plan-shortest-path");
        shortest_path_parity(&StoreProductTopology::new(snapshot(&fx)), &fx);
        shortest_path_parity(&TopologyImpl::store(snapshot(&fx)), &fx);
    }

    #[test]
    fn the_operator_after_the_last_id_panics() {
        let fx = fixture("plan-exhausted");
        let topo = StoreProductTopology::new(snapshot(&fx));
        let at = |next: u16| Plan::<CollectProfile> {
            topology: &topo,
            root: Box::new(NodesByIds::new(OpId(0), Vec::new(), 0)),
            next,
        };
        let last = at(u16::MAX - 1).limit(1);
        assert_eq!(last.next, u16::MAX, "OpId(65534) is the last id");
        let unwound = catch_unwind(AssertUnwindSafe(|| at(u16::MAX).limit(1)));
        assert_panicked_with(unwound.map(|_| ()), "a plan has at most 65,535 operators");
    }
}
