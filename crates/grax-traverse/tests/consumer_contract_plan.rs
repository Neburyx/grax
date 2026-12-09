//! Criterion 2-a's value positions (story V7-1): the fluent plan as the consumers spell it. The
//! §1g legs are V7-5's.
//!
//! - `drive_plan_into_sink` (`grax-query/src/execute.rs:2165-2187`): its signature and where clause
//!   verbatim, over a stand-in `ExecSink`, called with a `Plan` over the default topology and one
//!   over `TopologyImpl<SnapshotRead>`.
//! - `ReadTxn::fluent` (`grax/src/fluent.rs:63-79`, `:118-121`): the HRTB closure bound verbatim,
//!   called with an `expand(..).filter(..)` closure literal (`grax/tests/embedded_gate.rs:1697`).

use grax_core::{
    DatabaseId, Direction, MemoryGovernor, NodeId, PropMap, RelTypeId, ResultCell, RowBatch,
};
use grax_storage::{Database, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, TopologyImpl};
use grax_traverse::{
    Caps, EvalCell, ExecCtx, Frame, NoProfile, Plan, PlanTopology, ProfileSink, TraverseError,
};

/// Stand-in for `grax_query::ExecSink` (`execute.rs:95-100`).
trait ExecSink {
    fn accept_rows(&mut self, columns: Vec<String>, batch: RowBatch);
}

/// Every delivery, with its rows as node ids.
#[derive(Default)]
struct Captured(Vec<(Vec<String>, Vec<Vec<NodeId>>)>);

impl ExecSink for Captured {
    fn accept_rows(&mut self, columns: Vec<String>, batch: RowBatch) {
        let node = |cell: &ResultCell| match cell {
            ResultCell::Node(n) => n.id,
            other => panic!("not a node: {other:?}"),
        };
        let rows = batch.rows().iter().map(|r| r.iter().map(node).collect());
        self.0.push((columns, rows.collect()));
    }
}

/// `execute.rs:2165-2187`, with `ExecError` as `TraverseError` and the shared delivery core
/// (`drive_materialize_into_sink`, V7-5) inlined.
#[allow(clippy::too_many_arguments)]
fn drive_plan_into_sink<'t, 'p, P, T>(
    plan: grax_traverse::Plan<'t, P, T>,
    db: DatabaseId,
    outputs: Vec<usize>,
    columns: Vec<String>,
    frame: Frame,
    governor: &'t MemoryGovernor,
    caps: Caps,
    profile: &'p P,
    sink: &mut impl ExecSink,
) -> Result<(), TraverseError>
where
    P: ProfileSink + 't,
    T: PlanTopology + ?Sized,
{
    let ctx = ExecCtx::new(profile, governor, caps);
    let mat = plan.materialize(db, outputs, frame);
    let batch = mat.into_batch(&ctx)?;
    sink.accept_rows(columns, batch);
    Ok(())
}

/// `fluent.rs:63-79`, `:118-121`: the closure builds a `Plan` seeded over the held topology, and
/// the frame is sized by the default caps.
fn fluent<F>(
    topo: &TopologyImpl<SnapshotRead>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    seed_ids: Vec<NodeId>,
    outputs: Vec<usize>,
    build: F,
) -> Result<Captured, TraverseError>
where
    F: for<'e> FnOnce(
        Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
    ) -> Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
{
    let caps = Caps::default();
    let plan = Plan::from_ids(topo, seed_ids, 0);
    let plan = build(plan);
    let frame = Frame::new(3, caps.max_path_len);
    let columns = outputs.iter().map(|o| format!("c{o}")).collect();
    let mut sink = Captured::default();
    let profile = NoProfile;
    drive_plan_into_sink(
        plan, db, outputs, columns, frame, governor, caps, &profile, &mut sink,
    )?;
    Ok(sink)
}

/// `a -0-> b -0-> c -0-> a` and `a -1-> c`; the authority removes the database on drop.
struct Graph {
    _authority: TemporaryCleanupAuthority,
    owned: OwnedTemporaryDatabase<Database>,
    nodes: [NodeId; 3],
}

fn graph(tag: &str) -> Graph {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p))
        .expect("create the database");
    let db = owned.handle();
    let nodes: [NodeId; 3] =
        std::array::from_fn(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"));
    let [a, b, c] = nodes;
    for (from, to, ty) in [(a, b, 0), (b, c, 0), (c, a, 0), (a, c, 1)] {
        db.create_edge(from, to, RelTypeId(ty), PropMap::new())
            .expect("edge");
    }
    Graph {
        _authority: authority,
        owned,
        nodes,
    }
}

/// Drives `plan` into a fresh sink, naming each output column `c<slot>`; returns the deliveries.
fn drive<T: PlanTopology + ?Sized>(
    plan: Plan<'_, NoProfile, T>,
    db: &Database,
    gov: &MemoryGovernor,
    outputs: Vec<usize>,
) -> Vec<(Vec<String>, Vec<Vec<NodeId>>)> {
    let mut sink = Captured::default();
    let columns = outputs.iter().map(|o| format!("c{o}")).collect();
    let (id, frame, caps) = (db.database_id(), Frame::new(3, 8), Caps::default());
    drive_plan_into_sink(
        plan, id, outputs, columns, frame, gov, caps, &NoProfile, &mut sink,
    )
    .expect("drive");
    sink.0
}

#[test]
fn drive_plan_into_sink_takes_both_topologies() {
    let g = graph("plan-mirror-drive");
    let (db, [a, b, c]) = (g.owned.handle(), g.nodes);
    let gov = MemoryGovernor::new(1 << 20);
    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let plan: Plan<'_, NoProfile> = Plan::from_ids(&store, vec![a, b], 0);
    let plan = plan.expand(0, 1, 2, Direction::Outgoing, Some(RelTypeId(0)));
    let want = (vec!["c1".into()], vec![vec![b], vec![c]]);
    assert_eq!(drive(plan, db, &gov, vec![1]), [want]);

    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    let plan: Plan<'_, NoProfile, TopologyImpl<SnapshotRead>> =
        Plan::from_ids(&selector, vec![c], 0);
    let plan = plan.expand(0, 1, 2, Direction::Outgoing, None);
    let want = (vec!["c0".into(), "c1".into()], vec![vec![c, a]]);
    assert_eq!(drive(plan, db, &gov, vec![0, 1]), [want]);
    assert_eq!(gov.in_use(), 0);
}

#[test]
fn fluent_takes_an_expand_filter_closure() {
    let g = graph("plan-mirror-fluent");
    let (db, [a, _, c]) = (g.owned.handle(), g.nodes);
    let gov = MemoryGovernor::new(1 << 20);
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    let id = db.database_id();
    let sink = fluent(&selector, id, &gov, vec![a], vec![0, 1], |plan| {
        let to_c = move |f: &Frame| Ok(matches!(f.get(1), EvalCell::NodeRef(n) if *n == c));
        plan.expand(0, 1, 2, Direction::Outgoing, None)
            .filter(Box::new(to_c))
    })
    .expect("fluent");
    let want = (vec!["c0".into(), "c1".into()], vec![vec![a, c]]);
    assert_eq!(sink.0, [want]);
}
