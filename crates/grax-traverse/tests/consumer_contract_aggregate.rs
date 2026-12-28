//! The aggregation surface `grax-query` uses.
//!
//! - `AggKind` is imported at `execute.rs:42` and named by path, all seven variants, at
//!   `execute.rs:3872-3882` and `phase4_agg.rs:27-38`; it is printed with `{kind:?}` and reused after
//!   a by-value call (`phase4_agg.rs:748-753`), so it is `Copy + Debug`.
//! - `aggregate_over(kind, cells, db)` takes the kind, a `Vec<EvalCell>` and a `DatabaseId` by value
//!   and returns `Result<EvalCell, TraverseError>` (`phase4_agg.rs:21`, `:154`); an overflow is
//!   matched as `Err(TraverseError::Arithmetic(_))` (`:697-700`).
//!
//! - `GroupColumn { key, out_slot }` and `AggColumn { kind, arg, out_slot }` are built as struct
//!   literals with exactly these fields, `key` and `arg` being `ProjectFn`s (`execute.rs:3834-3843`).
//! - `Aggregate::new(id, child, groups, aggs, db)` is boxed into a `Box<dyn Operator<P> + 't>`
//!   under `maybe_timed` (`execute.rs:3851-3854`).
//!
//! - `Sort` and `SortColumn` are imported at `execute.rs:42-47`. `SortColumn { key, descending }` is
//!   built as a struct literal with exactly these fields, `key` a `ProjectFn` (`execute.rs:4256-4259`,
//!   `:4279-4282`), after an `Aggregate` from `slot_read_fn` (`:4423`).
//! - `Sort::new(id, child, cols, db)` is boxed into a `Box<dyn Operator<P> + 't>` under
//!   `maybe_timed` (`execute.rs:4287`).
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! `aggregate` and `sort` modules' own tests.
//!
//! The flows at the end compose the operators as `compile_aggregate` (`execute.rs:3808-3856`, with
//! `maybe_distinct` over the out slots, `:3788-3800`) and both `compile_order_by` branches
//! (`:4245-4287`: `slot_read_fn` keys after an `Aggregate`, an expression key otherwise) build them,
//! every operator under `maybe_timed`, over `phase4_agg`'s people: `ORDER BY count(*) DESC` after a
//! grouped count (`phase4_agg.rs:526-535`), a `collect` made deterministic by an upstream `ORDER BY`
//! (`:449-471`), and a `Sort` breaker driving a later expansion across a `WITH` (`:893-916`). Each
//! runs over `StoreProductTopology<SnapshotRead>` and `TopologyImpl<SnapshotRead>` and must yield
//! the same row sequence (`phase4_gate.rs:577-660`).

use std::cell::Cell;

use grax_core::{
    DatabaseId, Direction, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, ResultCell, Value,
};
use grax_storage::{Database, QueryReadProduct, RangeTally, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use grax_traverse::{
    aggregate_over, AggColumn, AggKind, Aggregate, AllNodesScan, Caps, CollectProfile, Distinct,
    EvalCell, ExecCtx, Expand, Folded, Frame, GroupColumn, LabelRangeScan, MaterializeResults,
    NoProfile, OpId, Operator, Parts, ProfileSink, Project, ProjectFn, ScopeMark, SingleRow, Sort,
    SortColumn, StoredCount, Timed, TotalFn, TraverseError,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `phase4_agg.rs:27-38`, reversed: every variant by path, no wildcard.
fn func_name(kind: AggKind) -> &'static str {
    match kind {
        AggKind::CountStar => "count_star",
        AggKind::Count => "count",
        AggKind::Sum => "sum",
        AggKind::Avg => "avg",
        AggKind::Min => "min",
        AggKind::Max => "max",
        AggKind::Collect => "collect",
    }
}

fn copy_debug<T: Copy + std::fmt::Debug>(_: T) {}

/// The consumer's exact call shape (`phase4_agg.rs:154`).
fn fold(kind: AggKind, cells: Vec<EvalCell>, db: DatabaseId) -> Result<EvalCell, TraverseError> {
    aggregate_over(kind, cells, db)
}

#[test]
fn agg_kind_and_aggregate_over_shapes() {
    let kinds = [
        AggKind::CountStar,
        AggKind::Count,
        AggKind::Sum,
        AggKind::Avg,
        AggKind::Min,
        AggKind::Max,
        AggKind::Collect,
    ];
    for kind in kinds {
        copy_debug(kind);
        let inputs = vec![EvalCell::Value(Value::Int(2)), EvalCell::Value(Value::Null)];
        let got = fold(kind, inputs, DatabaseId(0));
        let label = format!("{kind:?}");
        let fine = match (func_name(kind), &got) {
            ("count_star", Ok(EvalCell::Value(Value::Int(2)))) => true,
            ("count" | "min" | "max", Ok(EvalCell::Value(Value::Int(n)))) => {
                *n == if kind == AggKind::Count { 1 } else { 2 }
            }
            ("sum", Ok(EvalCell::Value(Value::Int(2)))) => true,
            ("avg", Ok(EvalCell::Value(Value::Float(x)))) => *x == 2.0,
            ("collect", Ok(EvalCell::List(items))) => {
                matches!(items.as_slice(), [EvalCell::Value(Value::Int(2))])
            }
            _ => false,
        };
        assert!(fine, "{label}: {got:?}");
    }
    let big = || EvalCell::Value(Value::Int(i64::MAX));
    assert!(matches!(
        fold(AggKind::Sum, vec![big(), big()], DatabaseId(0)),
        Err(TraverseError::Arithmetic(_))
    ));
}

fn read_slot<'t>(slot: usize) -> ProjectFn<'t> {
    Box::new(move |frame: &Frame| Ok(frame.get(slot).clone()))
}

/// `compile_aggregate`'s construction (`execute.rs:3830-3854`): the columns as struct literals,
/// the operator boxed, optionally under `Timed`.
fn compile_aggregate<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    db: DatabaseId,
) -> BoxedOp<'t, P> {
    let groups: Vec<GroupColumn<'t>> = vec![GroupColumn {
        key: read_slot(0),
        out_slot: 1,
    }];
    let aggs: Vec<AggColumn<'t>> = vec![
        AggColumn {
            kind: AggKind::CountStar,
            arg: None,
            out_slot: 2,
        },
        AggColumn {
            kind: AggKind::Sum,
            arg: Some(read_slot(0)),
            out_slot: 3,
        },
    ];
    let op: BoxedOp<'t, P> = Box::new(Aggregate::new(id, child, groups, aggs, db));
    if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    }
}

#[test]
fn aggregate_and_columns_shapes() {
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let four: ProjectFn<'_> = Box::new(|_frame| Ok(EvalCell::Value(Value::Int(4))));
        let child = Project::new(OpId(1), Box::new(SingleRow::new(OpId(0))), vec![(0, four)]);
        let mut op = compile_aggregate(timed, OpId(2), Box::new(child), DatabaseId(0));
        let mut frame = Frame::new(4, 0);
        assert!(op.next(&mut frame, &ctx).expect("one group"));
        let cells: Vec<String> = (1..4).map(|s| format!("{:?}", frame.get(s))).collect();
        assert_eq!(cells, ["Value(Int(4))", "Value(Int(1))", "Value(Int(4))"]);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(profile.rows_for(OpId(2)), 1);
    }
}

/// Yields `n` rows without writing the frame (`set_slot` is crate-private); a `Project` above it
/// writes the slot.
struct Times(usize);

impl<P: ProfileSink> Operator<P> for Times {
    fn next(&mut self, _frame: &mut Frame, _ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let more = self.0 > 0;
        self.0 = self.0.saturating_sub(1);
        Ok(more)
    }
}

/// `compile_order_by`'s construction (`execute.rs:4245-4287`): the columns as struct literals over
/// a `slot_read_fn`-shaped key, the operator boxed, optionally under `Timed`.
fn compile_order_by<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    db: DatabaseId,
) -> BoxedOp<'t, P> {
    let cols: Vec<SortColumn<'t>> = vec![SortColumn {
        key: read_slot(0),
        descending: true,
    }];
    let op: BoxedOp<'t, P> = Box::new(Sort::new(id, child, cols, db));
    if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    }
}

#[test]
fn sort_and_columns_shapes() {
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let row = Cell::new(0);
        let value: ProjectFn<'_> = Box::new(move |_frame| {
            row.set(row.get() + 1);
            Ok(EvalCell::Value(Value::Int([2, 3, 1][row.get() - 1])))
        });
        let child = Project::new(OpId(1), Box::new(Times(3)), vec![(0, value)]);
        let mut op = compile_order_by(timed, OpId(2), Box::new(child), DatabaseId(0));
        let mut frame = Frame::new(1, 0);
        let mut got = Vec::new();
        while op.next(&mut frame, &ctx).expect("row") {
            got.push(format!("{:?}", frame.get(0)));
        }
        assert_eq!(got, ["Value(Int(3))", "Value(Int(2))", "Value(Int(1))"]);
        assert_eq!(profile.rows_for(OpId(2)), 3);
    }
}

// ---- Cross-cutting flows (V4-5): `compile_aggregate` and `compile_order_by` over both backings ---

/// `execute.rs:2771`: every operator optionally under `Timed`.
fn maybe_timed<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    op: BoxedOp<'t, P>,
) -> BoxedOp<'t, P> {
    if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    }
}

/// `execute.rs:3788-3800`: a `DISTINCT` breaker over `slots`, itself under `maybe_timed`.
fn maybe_distinct<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    op: BoxedOp<'t, P>,
    distinct: bool,
    slots: Vec<usize>,
) -> BoxedOp<'t, P> {
    if !distinct {
        return op;
    }
    maybe_timed(timed, id, Box::new(Distinct::new(id, op, slots)))
}

/// `execute.rs:4421-4425`: an `ORDER BY` key that reads an aggregate's output slot.
fn slot_read_fn<'a>(slot: usize) -> ProjectFn<'a> {
    Box::new(move |frame: &Frame| Ok(frame.get(slot).clone()))
}

/// The node in `slot`'s property `key`, or `NULL`: the stand-in for the consumer's `project_fn`
/// (`a.city`) and `project_fn_scoped` (`a.age`).
fn prop<'t, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    slot: usize,
    key: u32,
) -> ProjectFn<'t> {
    Box::new(move |frame: &Frame| {
        let EvalCell::NodeRef(id) = frame.get(slot) else {
            return Err(TraverseError::SlotNotNode(slot));
        };
        let node = view.node(*id, db)?.ok_or(TraverseError::Dangling("node"))?;
        let value = node.props.get(&PropKeyId(key)).cloned();
        Ok(EvalCell::Value(value.unwrap_or(Value::Null)))
    })
}

const NAME: u32 = 0;
const CITY: u32 = 1;
const AGE: u32 = 2;

#[derive(Clone, Copy)]
enum Flow {
    /// `MATCH (a)-[:KNOWS]->(b) RETURN a.city AS city, count(*) AS c ORDER BY count(*) DESC`.
    ByCount { distinct: bool },
    /// `MATCH (a) WITH a ORDER BY a.age RETURN collect(a.name)`.
    OrderedCollect { distinct: bool },
    /// `MATCH (a)-[:KNOWS]->(x) WITH a ORDER BY a.age MATCH (a)-[:KNOWS]->(b) RETURN a.name,
    /// b.name`; `mark: false` drops the `WITH`'s `ScopeMark` (control arm).
    BreakerThenExpand { mark: bool },
}

const SCAN: OpId = OpId(0);
const HOP: OpId = OpId(1);
const AGG: OpId = OpId(2);
const DISTINCT: OpId = OpId(3);
const SORT: OpId = OpId(4);
const PROJECT: OpId = OpId(5);
const MARK: OpId = OpId(6);
const HOP2: OpId = OpId(7);

/// The flow's operator tree into `MaterializeResults`: scan(a) in slot 0, an outgoing hop to slot
/// 1 over the edge in slot 2 where the flow has one, then the flow's own tail.
fn compile<'t, P: ProfileSink + 't, R: QueryReadProduct, T: Topology + ?Sized>(
    view: &'t R,
    topology: &'t T,
    db: DatabaseId,
    timed: bool,
    flow: Flow,
) -> MaterializeResults<'t, P, R> {
    let out = Direction::Outgoing;
    let scan = maybe_timed(timed, SCAN, Box::new(AllNodesScan::new(SCAN, view, 0)));
    let hop = |child| -> BoxedOp<'t, P> {
        let op = Expand::new(HOP, child, topology, 0, 1, 2, out, Some(RelTypeId(0)));
        maybe_timed(timed, HOP, Box::new(op))
    };
    let (op, outputs): (BoxedOp<'t, P>, Vec<usize>) = match flow {
        Flow::ByCount { distinct } => {
            let groups = vec![GroupColumn {
                key: prop(view, db, 0, CITY),
                out_slot: 3,
            }];
            let aggs = vec![AggColumn {
                kind: AggKind::CountStar,
                arg: None,
                out_slot: 4,
            }];
            let agg = Box::new(Aggregate::new(AGG, hop(scan), groups, aggs, db));
            let agg = maybe_distinct(
                timed,
                DISTINCT,
                maybe_timed(timed, AGG, agg),
                distinct,
                vec![3, 4],
            );
            let cols = vec![SortColumn {
                key: slot_read_fn(4),
                descending: true,
            }];
            let sort = maybe_timed(timed, SORT, Box::new(Sort::new(SORT, agg, cols, db)));
            let named = Project::new(PROJECT, sort, vec![(5, slot_read_fn(3))]);
            (maybe_timed(timed, PROJECT, Box::new(named)), vec![5, 4])
        }
        Flow::OrderedCollect { distinct } => {
            let cols = vec![SortColumn {
                key: prop(view, db, 0, AGE),
                descending: false,
            }];
            let sort = maybe_timed(timed, SORT, Box::new(Sort::new(SORT, scan, cols, db)));
            let aggs = vec![AggColumn {
                kind: AggKind::Collect,
                arg: Some(prop(view, db, 0, NAME)),
                out_slot: 3,
            }];
            let agg = Box::new(Aggregate::new(AGG, sort, Vec::new(), aggs, db));
            let agg = maybe_distinct(
                timed,
                DISTINCT,
                maybe_timed(timed, AGG, agg),
                distinct,
                vec![3],
            );
            (agg, vec![3])
        }
        Flow::BreakerThenExpand { mark } => {
            let cols = vec![SortColumn {
                key: prop(view, db, 0, AGE),
                descending: false,
            }];
            let mut op = maybe_timed(timed, SORT, Box::new(Sort::new(SORT, hop(scan), cols, db)));
            if mark {
                op = maybe_timed(timed, MARK, Box::new(ScopeMark::new(MARK, op)));
            }
            let again = Expand::new(HOP2, op, topology, 0, 3, 4, out, Some(RelTypeId(0)));
            let again = maybe_timed(timed, HOP2, Box::new(again));
            let names = vec![(6, prop(view, db, 0, NAME)), (7, prop(view, db, 3, NAME))];
            let named = Project::new(PROJECT, again, names);
            (maybe_timed(timed, PROJECT, Box::new(named)), vec![6, 7])
        }
    };
    MaterializeResults::from_product(OpId(8), op, view, db, outputs, Frame::new(8, 8))
}

/// A cell as a short string (`ResultCell` has no `PartialEq`).
fn render(cell: &ResultCell) -> String {
    match cell {
        ResultCell::Value(Value::Str(s)) => s.clone(),
        ResultCell::Value(Value::Int(n)) => n.to_string(),
        ResultCell::List(items) => format!(
            "[{}]",
            items.iter().map(render).collect::<Vec<_>>().join(",")
        ),
        other => panic!("unexpected cell {other:?}"),
    }
}

fn rows(batch: &grax_core::RowBatch) -> Vec<Vec<String>> {
    batch
        .rows()
        .iter()
        .map(|row| row.iter().map(render).collect())
        .collect()
}

/// The batch per timed arm, each checked for its `Aggregate`/`Sort` rows and a full release, then a
/// `NoProfile` run; every run must equal `expected`.
fn run_flow<T: Topology + ?Sized>(
    view: &SnapshotRead,
    topology: &T,
    db: DatabaseId,
    flow: Flow,
    expected: &[Vec<String>],
) {
    let (agg_rows, sort_rows) = match flow {
        Flow::ByCount { .. } => (Some(2), 2),
        Flow::OrderedCollect { .. } => (Some(1), 4),
        Flow::BreakerThenExpand { .. } => (None, 3),
    };
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(9);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let batch = compile(view, topology, db, timed, flow)
            .into_batch(&ctx)
            .expect("drive");
        assert_eq!(rows(&batch), expected);
        assert_eq!(profile.rows_for(SORT), sort_rows);
        if let Some(n) = agg_rows {
            assert_eq!(profile.rows_for(AGG), n);
        }
        if let Flow::ByCount { distinct: true } | Flow::OrderedCollect { distinct: true } = flow {
            assert_eq!(
                profile.rows_for(DISTINCT),
                agg_rows.expect("aggregate flow")
            );
        }
        drop(batch);
        assert_eq!(gov.in_use(), 0, "every charge released");
    }
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mat = compile::<NoProfile, _, _>(view, topology, db, false, flow);
    assert_eq!(rows(&mat.into_batch(&ctx).expect("drive")), expected);
}

/// `phase4_agg`'s people (name, city, age) and the `KNOWS` chain Alice→Bob→Carol→Dave; `flow` runs
/// over both snapshot backings.
fn over_people(label: &str, flow: Flow, expected: &[Vec<String>]) {
    let target = TemporaryDatabaseTarget::reserve(label).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let person = |name: &str, city: &str, age: i64| -> NodeId {
        let mut props = PropMap::new();
        props.insert(PropKeyId(NAME), Value::Str(name.to_owned()));
        props.insert(PropKeyId(CITY), Value::Str(city.to_owned()));
        props.insert(PropKeyId(AGE), Value::Int(age));
        db.create_node(Vec::new(), props).expect("node")
    };
    let alice = person("Alice", "NYC", 30);
    let bob = person("Bob", "NYC", 20);
    let carol = person("Carol", "LA", 35);
    let dave = person("Dave", "LA", 25);
    for (from, to) in [(alice, bob), (bob, carol), (carol, dave)] {
        db.create_edge(from, to, RelTypeId(0), PropMap::new())
            .expect("knows");
    }
    let view = db.snapshot_read().expect("snapshot");
    let db_id = db.database_id();
    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    run_flow(&view, &store, db_id, flow, expected);
    run_flow(&view, &selector, db_id, flow, expected);
}

fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.iter().map(|c| c.to_string()).collect())
        .collect()
}

#[test]
fn by_count_flow_runs_over_both_backings() {
    // Out-`KNOWS` per city: NYC (Alice, Bob) 2, LA (Carol) 1, by count descending.
    let expected = table(&[&["NYC", "2"], &["LA", "1"]]);
    for distinct in [false, true] {
        over_people("mirror-agg-by-count", Flow::ByCount { distinct }, &expected);
    }
}

#[test]
fn ordered_collect_flow_runs_over_both_backings() {
    // Names in age order: Bob 20, Dave 25, Alice 30, Carol 35.
    let expected = table(&[&["[Bob,Dave,Alice,Carol]"]]);
    for distinct in [false, true] {
        over_people(
            "mirror-agg-collect",
            Flow::OrderedCollect { distinct },
            &expected,
        );
    }
}

#[test]
fn breaker_then_expand_flow_runs_over_both_backings() {
    // Each `a` with an out-`KNOWS`, in age order (Bob 20, Alice 30, Carol 35), walks the edge it
    // was bound by again: the `WITH`'s `ScopeMark` opens a fresh uniqueness scope.
    let marked = table(&[&["Bob", "Carol"], &["Alice", "Bob"], &["Carol", "Dave"]]);
    over_people(
        "mirror-sort-expand",
        Flow::BreakerThenExpand { mark: true },
        &marked,
    );
    // Without it the buffered trail still holds that edge, so the second hop finds nothing.
    over_people(
        "mirror-sort-expand-unmarked",
        Flow::BreakerThenExpand { mark: false },
        &[],
    );
}

/// `execute.rs`'s `compile_stored_count`: a boxed read of one total and the slots it fills.
#[test]
fn stored_count_flow() {
    let governor = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default());
    let read: TotalFn<'_> = Box::new(|| Ok(3));
    let mut op = StoredCount::new(OpId(0), read, vec![0]);
    let mut frame = Frame::new(1, 0);
    assert!(op.next(&mut frame, &ctx).unwrap());
    assert!(!op.next(&mut frame, &ctx).unwrap());
}

/// `parallel.rs`'s shape: each chunk's ids through their own scan and aggregation, the later fold
/// taken into the first, and the whole handed to the statement's aggregation.
struct Chunks<'t> {
    read: &'t SnapshotRead,
    label: grax_core::LabelId,
    last_of_first: u64,
}

impl Parts<NoProfile> for Chunks<'_> {
    fn fold(
        &mut self,
        aggregate: &Aggregate<'_, NoProfile>,
        ctx: &ExecCtx<'_, NoProfile>,
    ) -> Result<Option<Folded>, TraverseError> {
        let tally = RangeTally::default();
        let chunk = |ids, frame: &mut Frame, folded: Folded| {
            let mut scan = LabelRangeScan::new(OpId(0), self.read, self.label, ids, &tally, 0);
            aggregate
                .fold(folded, &mut scan, frame, ctx)
                .map(|folded| folded.expect("a whole fold"))
        };
        let mut frame = Frame::new(3, 0);
        let first = aggregate.start_fold(ctx.governor)?;
        let mut first = chunk(0..=self.last_of_first, &mut frame, first)?;
        assert!(!first.by_node() && first.limit() == 0);
        let second = aggregate.start_part(ctx.governor, None)?;
        let second = chunk(self.last_of_first + 1..=u64::MAX, &mut frame, second)?;
        assert_eq!(first.rows() + second.rows(), 3);
        assert_eq!(tally.take(), (3, false));
        assert!(aggregate.absorb(&mut first, second, ctx)?);
        Ok(Some(first))
    }
}

#[test]
fn split_fold_flow() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("mirror-parts").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("A").unwrap();
    let ids: Vec<NodeId> = (0..3)
        .map(|_| write.create_node(vec![label], PropMap::new()).unwrap())
        .collect();
    write.commit().unwrap();
    let read = db.snapshot_read().unwrap();
    let governor = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default());

    let count = AggColumn {
        kind: AggKind::CountStar,
        arg: None,
        out_slot: 1,
    };
    let input = Box::new(SingleRow::new(OpId(0)));
    let mut op = Aggregate::new(OpId(1), input, Vec::new(), vec![count], db.database_id())
        .folding_in_parts(Box::new(Chunks {
            read: &read,
            label,
            last_of_first: ids[0].0,
        }));
    let mut frame = Frame::new(3, 0);
    assert!(op.next(&mut frame, &ctx).unwrap());
    assert!(matches!(frame.get(1), EvalCell::Value(Value::Int(3))));
    assert!(op.take_input().is_none(), "folded, so the input is gone");
}
