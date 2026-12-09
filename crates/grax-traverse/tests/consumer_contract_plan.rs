//! Criterion 2-b (story V7-5), over 2-a's value positions (story V7-1): the fluent plan as the
//! consumers spell it (inventory §1g).
//!
//! - `drive_materialize_into_sink` and `drive_plan_into_sink` (`grax-query/src/execute.rs:2102-2118`,
//!   `:2168-2186`): as written, with `ExecError` as `TraverseError`, over a stand-in `ExecSink`.
//! - `FluentSink` and `ReadTxn::fluent` (`grax/src/fluent.rs:31-150`): as written without comments,
//!   over a stand-in `ReadTxn` that holds one snapshot of a real database.
//! - The closures of `grax/tests/embedded_gate.rs:1690-1700`, `:1809-1810` and `:1856-1863`.

use grax_core::{
    DatabaseId, Direction, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId, ResultCell,
    RowBatch,
};
use grax_storage::{Database, QueryReadProduct, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, TopologyImpl};
use grax_traverse::{
    Caps, EvalCell, ExecCtx, Expand, Filter, Frame, MaterializeResults, NoProfile, NodesByIds,
    OpId, Plan, PlanTopology, Predicate, ProfileSink, ResultRow, TraverseError,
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
        let rows = batch.rows().iter().map(|r| r.iter().map(node).collect());
        self.0.push((columns, rows.collect()));
    }
}

fn node(cell: &ResultCell) -> NodeId {
    match cell {
        ResultCell::Node(n) => n.id,
        other => panic!("not a node: {other:?}"),
    }
}

/// `execute.rs:2102-2118`.
fn drive_materialize_into_sink<'t, P, R>(
    mat: MaterializeResults<'t, P, R>,
    columns: Vec<String>,
    ctx: &ExecCtx<'_, P>,
    sink: &mut impl ExecSink,
) -> Result<(), TraverseError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
{
    let batch = mat.into_batch(ctx)?;
    sink.accept_rows(columns, batch);
    Ok(())
}

/// `execute.rs:2168-2186`.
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
    T: grax_traverse::PlanTopology + ?Sized,
{
    let ctx = ExecCtx::new(profile, governor, caps);
    let mat = plan.materialize(db, outputs, frame);
    drive_materialize_into_sink(mat, columns, &ctx, sink)
}

/// The facade side, spelled as in `grax`.
mod facade {
    use super::{drive_plan_into_sink, Database, ExecSink, ResultRow, SnapshotRead, TopologyImpl};
    use grax_core::NodeId;
    use grax_traverse::{Caps, Frame, NoProfile, Plan, TraverseError};

    /// Stand-in for `grax_query::ResultSet` (`execute.rs:73-76`).
    #[derive(Debug)]
    pub struct CollectedResultSet {
        pub columns: Vec<String>,
        pub rows: Vec<ResultRow>,
    }

    /// Stand-in for the `grax::Error` arms `fluent` returns.
    #[derive(Debug)]
    pub enum Error {
        FluentColumnArity { outputs: usize, columns: usize },
        InvalidSlot { slot: usize, total_slots: usize },
        Traverse(TraverseError),
    }

    impl From<TraverseError> for Error {
        fn from(e: TraverseError) -> Self {
            Error::Traverse(e)
        }
    }

    pub type Result<T> = std::result::Result<T, Error>;

    /// Stand-in for `grax::ReadTxn` (`grax/src/db.rs:947-953`): one snapshot, held.
    pub struct ReadTxn<'d> {
        db: &'d Database,
        topo: TopologyImpl<SnapshotRead>,
    }

    impl<'d> ReadTxn<'d> {
        pub fn begin(db: &'d Database) -> Self {
            let topo = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
            Self { db, topo }
        }

        fn topo(&self) -> &TopologyImpl<SnapshotRead> {
            &self.topo
        }

        fn database(&self) -> &Database {
            self.db
        }
    }

    #[derive(Default)]
    struct FluentSink {
        delivered: Option<(Vec<String>, grax_core::RowBatch)>,
    }

    impl ExecSink for FluentSink {
        fn accept_rows(&mut self, columns: Vec<String>, batch: grax_core::RowBatch) {
            self.delivered = Some((columns, batch));
        }
    }

    impl ReadTxn<'_> {
        pub fn fluent<F>(
            &self,
            seed_ids: Vec<NodeId>,
            seed_slot: usize,
            total_slots: usize,
            outputs: Vec<usize>,
            columns: Vec<String>,
            build: F,
        ) -> Result<CollectedResultSet>
        where
            F: for<'e> FnOnce(
                Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
            ) -> Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
        {
            if outputs.len() != columns.len() {
                return Err(Error::FluentColumnArity {
                    outputs: outputs.len(),
                    columns: columns.len(),
                });
            }
            if seed_slot >= total_slots {
                return Err(Error::InvalidSlot {
                    slot: seed_slot,
                    total_slots,
                });
            }
            for &out in &outputs {
                if out >= total_slots {
                    return Err(Error::InvalidSlot {
                        slot: out,
                        total_slots,
                    });
                }
            }
            let caps = Caps::default();
            let plan = Plan::from_ids(self.topo(), seed_ids, seed_slot);
            let plan = build(plan);
            let frame = Frame::new(total_slots, caps.max_path_len);

            let mut sink = FluentSink::default();
            let profile = NoProfile;
            drive_plan_into_sink(
                plan,
                self.database().database_id(),
                outputs,
                columns,
                frame,
                self.database().governor(),
                caps,
                &profile,
                &mut sink,
            )?;
            let (columns, batch) = sink.delivered.expect(
                "drive_plan_into_sink returned Ok, so accept_rows delivered exactly one batch",
            );
            Ok(CollectedResultSet {
                columns,
                rows: batch.into_rows(),
            })
        }
    }
}

use facade::{Error, ReadTxn};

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

/// The columns of `embedded_gate.rs:1695`.
fn ab() -> Vec<String> {
    vec!["a".to_string(), "b".to_string()]
}

/// Each row's node ids.
fn ids(rows: &[ResultRow]) -> Vec<Vec<NodeId>> {
    rows.iter().map(|r| r.iter().map(node).collect()).collect()
}

/// `embedded_gate.rs:1689-1700`: `KNOWS` (type 0) out of each seed, filtered by the gate's
/// keep-all closure; returns each row's node ids.
fn gate(rtx: &ReadTxn<'_>, seeds: Vec<NodeId>) -> Vec<Vec<NodeId>> {
    let knows = RelTypeId(0);
    let rs = rtx
        .fluent(seeds, 0, 3, vec![0, 2], ab(), |plan| {
            plan.expand(0, 2, 1, Direction::Outgoing, Some(knows))
                .filter(Box::new(|_frame| -> Result<bool, TraverseError> {
                    Ok(true)
                }))
        })
        .expect("fluent");
    assert_eq!(rs.columns, ab());
    ids(&rs.rows)
}

/// Keeps the rows whose slot 2 holds `c`.
fn ends_at(c: NodeId) -> Predicate<'static> {
    Box::new(move |f: &Frame| Ok(matches!(f.get(2), EvalCell::NodeRef(n) if *n == c)))
}

/// `NodesByIds → Expand → Filter → MaterializeResults` by hand, ids in build order, over a fresh
/// snapshot, the frame sized as `fluent` sizes it.
fn hand_built(db: &Database, seeds: Vec<NodeId>, pred: Predicate<'_>) -> Vec<ResultRow> {
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let seed = Box::new(NodesByIds::new(OpId(0), seeds, 0));
    let (out, knows) = (Direction::Outgoing, Some(RelTypeId(0)));
    let expand = Expand::new(OpId(1), seed, &topo, 0, 2, 1, out, knows);
    let filter = Box::new(Filter::new(OpId(2), Box::new(expand), pred));
    let (id, frame) = (
        db.database_id(),
        Frame::new(3, Caps::default().max_path_len),
    );
    let read = topo.query_read();
    let mat = MaterializeResults::from_product(OpId(3), filter, read, id, vec![0, 2], frame);
    let ctx = ExecCtx::new(&NoProfile, db.governor(), Caps::default());
    mat.into_batch(&ctx).expect("hand-built").into_rows()
}

fn output_charge(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::OutputChannel)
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
fn drive_plan_into_sink_takes_a_plan_over_a_write_local_read() {
    let g = graph("plan-mirror-local");
    let (db, [a, b, c]) = (g.owned.handle(), g.nodes);
    let gov = MemoryGovernor::new(1 << 20);
    let write = db.begin_write().expect("write");
    write
        .create_edge(b, a, RelTypeId(1), PropMap::new())
        .expect("edge");
    let local = StoreProductTopology::new(write.local_read());
    let plan = Plan::from_ids(&local, vec![a, b, c], 0);
    let plan = plan.expand(0, 1, 2, Direction::Outgoing, Some(RelTypeId(1)));
    let want = (vec!["c0".into(), "c1".into()], vec![vec![a, c], vec![b, a]]);
    assert_eq!(drive(plan, db, &gov, vec![0, 1]), [want]);
    drop(local);
    drop(write);
    assert_eq!(gov.in_use(), 0);
}

#[test]
fn fluent_closure_equals_the_hand_built_tree() {
    let g = graph("plan-mirror-fluent");
    let (db, [a, b, c]) = (g.owned.handle(), g.nodes);
    let rtx = ReadTxn::begin(db);
    assert_eq!(gate(&rtx, vec![a, b, c]), [[a, b], [b, c], [c, a]]);
    let keep_all: Predicate<'_> = Box::new(|_| Ok(true));
    let hand = hand_built(db, vec![a, b, c], keep_all);
    assert_eq!(ids(&hand), [[a, b], [b, c], [c, a]]);

    let rs = rtx.fluent(vec![a, b, c], 0, 3, vec![0, 2], ab(), |plan| {
        plan.expand(0, 2, 1, Direction::Outgoing, Some(RelTypeId(0)))
            .filter(ends_at(c))
    });
    let rows = rs.expect("fluent").rows;
    assert_eq!(ids(&rows), [[b, c]]);
    let hand = hand_built(db, vec![a, b, c], ends_at(c));
    assert_eq!(format!("{rows:?}"), format!("{hand:?}"));
    assert_eq!(output_charge(db), 0);
}

#[test]
fn fluent_over_no_seeds_yields_no_rows_and_bad_slots_are_refused_up_front() {
    let g = graph("plan-mirror-empty");
    let db = g.owned.handle();
    let rtx = ReadTxn::begin(db);
    let x = || vec!["x".to_string()];
    let rs = rtx.fluent(Vec::new(), 0, 2, vec![1], x(), |plan| plan.limit(10));
    let rs = rs.expect("limit over no seeds");
    assert!(rs.rows.is_empty());
    assert_eq!(rs.columns, x());
    let rs = rtx.fluent(Vec::new(), 0, 3, vec![0], x(), |plan| plan);
    assert!(rs.expect("identity").rows.is_empty());
    let rs = rtx.fluent(vec![g.nodes[1]], 1, 2, vec![1], x(), |plan| plan);
    assert_eq!(ids(&rs.expect("seeded into slot 1").rows), [[g.nodes[1]]]);

    let refused = |r: facade::Result<_>| match r.expect_err("refused") {
        Error::FluentColumnArity { outputs, columns } => ("arity", outputs, columns),
        Error::InvalidSlot { slot, total_slots } => ("slot", slot, total_slots),
        Error::Traverse(e) => panic!("{e:?}"),
    };
    let r = rtx.fluent(Vec::new(), 0, 2, vec![5], x(), |plan| plan.limit(10));
    assert_eq!(refused(r), ("slot", 5, 2));
    let r = rtx.fluent(Vec::new(), 2, 2, vec![0], x(), |plan| plan);
    assert_eq!(refused(r), ("slot", 2, 2));
    let r = rtx.fluent(Vec::new(), 0, 2, vec![0, 2], ab(), |plan| plan);
    assert_eq!(refused(r), ("slot", 2, 2));
    let r = rtx.fluent(Vec::new(), 0, 3, vec![0], ab(), |plan| plan);
    assert_eq!(refused(r), ("arity", 1, 2));
    let r = rtx.fluent(Vec::new(), 0, 2, vec![5], ab(), |plan| plan);
    assert_eq!(refused(r), ("arity", 1, 2));
}

#[test]
fn fluent_reads_the_held_snapshot_and_a_reopened_database() {
    let g = graph("plan-mirror-held");
    let (db, [a, b, c]) = (g.owned.handle(), g.nodes);
    let rtx = ReadTxn::begin(db);
    db.create_edge(b, a, RelTypeId(0), PropMap::new())
        .expect("edge");
    assert_eq!(gate(&rtx, vec![b]), [[b, c]]);
    let fresh = ReadTxn::begin(db);
    assert_eq!(gate(&fresh, vec![b]), [[b, c], [b, a]]);
    drop((rtx, fresh));

    let Graph {
        _authority: authority,
        owned,
        ..
    } = g;
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    let rtx = ReadTxn::begin(owned.handle());
    assert_eq!(gate(&rtx, vec![b]), [[b, c], [b, a]]);
}

#[test]
fn a_failed_drive_delivers_nothing_and_releases_the_output_charge() {
    let g = graph("plan-mirror-cap");
    let (db, [a, b, c]) = (g.owned.handle(), g.nodes);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let (id, gov) = (db.database_id(), db.governor());
    let caps = Caps {
        max_rows: 2,
        ..Caps::default()
    };
    let run = |seeds: Vec<NodeId>, sink: &mut Captured| {
        let (plan, n) = (Plan::from_ids(&topo, seeds, 0), vec!["n".to_string()]);
        let frame = Frame::new(1, caps.max_path_len);
        drive_plan_into_sink(plan, id, vec![0], n, frame, gov, caps, &NoProfile, sink)
    };
    let mut sink = Captured::default();
    let r = run(vec![a, b, c], &mut sink);
    assert!(matches!(r, Err(TraverseError::Cap("max_rows"))), "{r:?}");
    assert!(sink.0.is_empty(), "accept_rows is never called on failure");
    assert_eq!(output_charge(db), 0);
    run(vec![a, b], &mut sink).expect("two rows fit");
    assert_eq!(sink.0, [(vec!["n".to_string()], vec![vec![a], vec![b]])]);
    assert_eq!(output_charge(db), 0);

    // A predicate error after one kept row reaches the facade as its `Traverse` arm.
    let rtx = ReadTxn::begin(db);
    let r = rtx.fluent(vec![a, b, c], 0, 1, vec![0], vec!["n".into()], |plan| {
        plan.filter(Box::new(move |f: &Frame| match f.get(0) {
            EvalCell::NodeRef(n) if *n == b => Err(TraverseError::Arithmetic("division by zero")),
            _ => Ok(true),
        }))
    });
    let err = r.expect_err("the filter fails on b");
    assert!(
        matches!(err, Error::Traverse(TraverseError::Arithmetic(_))),
        "{err:?}"
    );
    assert_eq!(output_charge(db), 0);

    // `fluent` charges the database's own governor (`fluent.rs:132`): a near-full one refuses.
    let rtx = ReadTxn::begin(db);
    let free = gov.cap() - gov.in_use() - 1;
    let hold = gov.try_reserve(MemoryOwner::Query, free).expect("hold");
    let r = rtx.fluent(vec![a], 0, 1, vec![0], vec!["n".into()], |plan| plan);
    let refused = matches!(r, Err(Error::Traverse(TraverseError::Resource(_))));
    assert!(refused, "{r:?}");
    drop(hold);
    assert_eq!(output_charge(db) + gov.in_use_by(MemoryOwner::Query), 0);
}
