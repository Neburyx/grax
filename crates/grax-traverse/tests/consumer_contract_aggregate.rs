//! The aggregation surface `grax-query` uses (inventory §1d).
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
//! `aggregate` module's own tests.

use std::cell::Cell;

use grax_core::{DatabaseId, MemoryGovernor, Value};
use grax_traverse::{
    aggregate_over, AggColumn, AggKind, Aggregate, Caps, CollectProfile, EvalCell, ExecCtx, Frame,
    GroupColumn, OpId, Operator, ProfileSink, Project, ProjectFn, SingleRow, Sort, SortColumn,
    Timed, TraverseError,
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
