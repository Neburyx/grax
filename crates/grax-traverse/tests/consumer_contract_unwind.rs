//! The `UNWIND` surface (the `ApplyUnwind` and `UnwindSource` rows).
//!
//! For a parameter and for a property of a map, `execute.rs`'s `lower_unwind` builds
//! `UnwindSource::Parameter` and `UnwindSource::Property` and passes them to `ApplyUnwind::new`,
//! with no child for a leading generator and one after `WITH`.
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! operator's own tests.
//!
//! The rest mirrors those two arms (over a stand-in for the consumer's expression kinds) and
//! the arm under `maybe_timed` (`execute.rs:2771-2777`), then runs the consumer's `UNWIND` flows
//! over a real database to a `RETURN` batch: leading, post-`WITH` and nested generators
//! (`phase6b_slice4b_live.rs:227-397`), and R16's read shape, two `ApplySeek`s correlated on the
//! generated row over a leading `ApplyUnwind` (`phase6b_slice4f.rs:19-21`, `:145-167`). Under
//! `control-test`, `control_test` is used as `run_armed_control` uses it
//! (`phase6b_slice4d.rs:1781-1818`, `:1850-1858`) plus the direct `on_mutation()` call (`:897`).

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use grax_core::cmp::total_cmp;
use grax_core::{
    DatabaseId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, ResultCell, Value,
};
use grax_storage::{Database, QueryReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    Admit, Admitted, AppliedSeekFn, ApplySeek, ApplyUnwind, Caps, CollectProfile, EvalCell,
    ExecCtx, Frame, ItemFn, LabelScan, ListItem, MaterializeResults, OpId, Operator, Project,
    ProjectFn, SingleRow, Timed, TraverseError, UnwindExpr, UnwindSource,
};

#[cfg(feature = "control-test")]
use grax_traverse::control_test;

type BoxedOp<'t> = Box<dyn Operator<CollectProfile> + 't>;

/// `execute.rs:3600-3606`: both variants, from borrowed names as the consumer clones them.
fn lower(parameter: Option<&String>, property: (usize, &String)) -> UnwindSource {
    match parameter {
        Some(name) => UnwindSource::Parameter(name.clone()),
        None => UnwindSource::Property {
            slot: property.0,
            key: property.1.clone(),
        },
    }
}

/// The unwound slot of every row `op` yields.
fn drive(mut op: BoxedOp<'_>, ctx: &ExecCtx<'_, CollectProfile>) -> Vec<i64> {
    let mut frame = Frame::new(2, 0);
    let mut got = Vec::new();
    while op.next(&mut frame, ctx).expect("row") {
        match frame.get(1) {
            EvalCell::Value(Value::Int(i)) => got.push(*i),
            cell => panic!("slot 1 holds {cell:?}"),
        }
    }
    got
}

#[test]
fn unwind_shapes() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let name = "rows".to_string();
    let key = "items".to_string();
    let params = HashMap::from([(
        name.clone(),
        Value::List(vec![Value::Int(10), Value::Int(20)]),
    )]);

    let source = lower(Some(&name), (0, &key));
    assert_eq!(source, UnwindSource::Parameter("rows".into()));
    let op: BoxedOp<'_> = Box::new(ApplyUnwind::new(OpId(1), None, source.clone(), &params, 1));
    assert_eq!(drive(op, &ctx), [10, 20]);

    let child: Option<BoxedOp<'_>> = Some(Box::new(SingleRow::new(OpId(0))));
    let op: BoxedOp<'_> = Box::new(ApplyUnwind::new(OpId(1), child, source, &params, 1));
    assert_eq!(drive(op, &ctx), [10, 20]);

    let source = lower(None, (0, &key));
    let child: Option<BoxedOp<'_>> = Some(Box::new(SingleRow::new(OpId(0))));
    let op: BoxedOp<'_> = Box::new(ApplyUnwind::new(OpId(1), child, source, &params, 1));
    assert!(drive(op, &ctx).is_empty(), "slot 0 holds no map");
    assert_eq!(profile.rows_for(OpId(1)), 4);
    assert_eq!(gov.in_use(), 0);
}

// ---- `lower_unwind_source` and the compile arm ----------------------------------------------

/// The `ast::ExprKind` arms `lower_unwind_source` matches (`ast.rs:37-49`); `Literal` stands for
/// every other kind, which it refuses unread.
enum Expr {
    Literal,
    Parameter(String),
    Variable(String),
    PropertyAccess(Box<Expr>, String),
}

/// `ExecError::Unsupported` with `logical.rs:262-263`'s text.
#[derive(Debug, PartialEq)]
enum ExecError {
    Unsupported(&'static str),
}

const APPLY_UNWIND_SOURCE_UNRESOLVED: &str = "UNWIND source did not resolve to an admitted shape";

/// `execute.rs:3597-3615`, `cur_scope` holding each variable's slot.
fn lower_unwind_source(
    cur_scope: &BTreeMap<String, usize>,
    source: &Expr,
) -> Result<UnwindSource, ExecError> {
    let unresolved = || ExecError::Unsupported(APPLY_UNWIND_SOURCE_UNRESOLVED);
    match source {
        Expr::Parameter(name) => Ok(UnwindSource::Parameter(name.clone())),
        Expr::PropertyAccess(base, key) => match &**base {
            Expr::Variable(name) => match cur_scope.get(name) {
                Some(slot) => Ok(UnwindSource::Property {
                    slot: *slot,
                    key: key.clone(),
                }),
                None => Err(unresolved()),
            },
            _ => Err(unresolved()),
        },
        _ => Err(unresolved()),
    }
}

/// `execute.rs:2928-2945`: the child is already compiled; the source is lowered, then the generator
/// is boxed under `maybe_timed` (`:2771-2777`).
fn compile_unwind<'t>(
    timed: bool,
    id: OpId,
    child: Option<BoxedOp<'t>>,
    cur_scope: &BTreeMap<String, usize>,
    source: &Expr,
    params: &'t HashMap<String, Value>,
    slot: usize,
) -> Result<BoxedOp<'t>, ExecError> {
    let source = lower_unwind_source(cur_scope, source)?;
    let op: BoxedOp<'t> = Box::new(ApplyUnwind::new(id, child, source, params, slot));
    Ok(if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    })
}

fn param(name: &str) -> Expr {
    Expr::Parameter(name.to_string())
}

/// `<var>.<key>`.
fn field(var: &str, key: &str) -> Expr {
    Expr::PropertyAccess(Box::new(Expr::Variable(var.to_string())), key.to_string())
}

#[test]
fn lower_unwind_source_arms() {
    let scope = BTreeMap::from([("r".to_string(), 3)]);
    assert_eq!(
        lower_unwind_source(&scope, &param("rows")),
        Ok(UnwindSource::Parameter("rows".into()))
    );
    assert_eq!(
        lower_unwind_source(&scope, &field("r", "items")),
        Ok(UnwindSource::Property {
            slot: 3,
            key: "items".into()
        })
    );
    let refused = Err(ExecError::Unsupported(APPLY_UNWIND_SOURCE_UNRESOLVED));
    assert_eq!(lower_unwind_source(&scope, &field("q", "items")), refused);
    let literal_base = Expr::PropertyAccess(Box::new(Expr::Literal), "k".into());
    assert_eq!(lower_unwind_source(&scope, &literal_base), refused);
    assert_eq!(
        lower_unwind_source(&scope, &Expr::Variable("r".into())),
        refused
    );
    assert_eq!(lower_unwind_source(&scope, &Expr::Literal), refused);
}

#[test]
fn compile_arm_axes() {
    let params = HashMap::from([(
        "rows".to_string(),
        Value::List(vec![Value::Int(10), Value::Int(20)]),
    )]);
    let scope = BTreeMap::new();
    for timed in [false, true] {
        for driven in [false, true] {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let child: Option<BoxedOp<'_>> = driven.then(|| {
                let unit: BoxedOp<'_> = Box::new(SingleRow::new(OpId(0)));
                unit
            });
            let op = compile_unwind(timed, OpId(1), child, &scope, &param("rows"), &params, 1)
                .expect("a parameter source lowers");
            assert_eq!(drive(op, &ctx), [10, 20]);
            assert_eq!(profile.rows_for(OpId(1)), 2, "timed records time only");
            assert_eq!(gov.in_use(), 0);
        }
    }
    let unresolved = compile_unwind(false, OpId(1), None, &scope, &field("r", "k"), &params, 1);
    let Err(ExecError::Unsupported(reason)) = unresolved else {
        panic!("an unresolved source refuses")
    };
    assert_eq!(reason, APPLY_UNWIND_SOURCE_UNRESOLVED);
}

// ---- flows over a real database --------------------------------------------------------------

const ANCHOR: LabelId = LabelId(1);
const PERSON: LabelId = LabelId(2);
const KEY: PropKeyId = PropKeyId(0);
const UNWIND: OpId = OpId(0);
const INNER: OpId = OpId(1);
const OUTER: OpId = OpId(2);
const RETURN: OpId = OpId(3);
const MAT: OpId = OpId(4);

/// Three anchors, then persons with `key` 1, 1, 2, 2, 2.
struct Graph {
    anchors: Vec<NodeId>,
    persons: Vec<NodeId>,
}

fn over_db(label: &str, body: impl FnOnce(&Database, &Graph)) {
    let target = TemporaryDatabaseTarget::reserve(label).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let node = |label: LabelId, props: PropMap| db.create_node(vec![label], props).expect("node");
    let anchors = (0..3).map(|_| node(ANCHOR, PropMap::new())).collect();
    let persons = [1, 1, 2, 2, 2]
        .map(|k| node(PERSON, PropMap::from([(KEY, Value::Int(k))])))
        .to_vec();
    body(db, &Graph { anchors, persons });
}

/// A returned cell: a value by `Debug` (`Value` has no `PartialEq`), a node as `n<id>`.
fn render(cell: &ResultCell) -> String {
    match cell {
        ResultCell::Value(value) => format!("{value:?}"),
        ResultCell::Node(node) => format!("n{}", node.id.0),
        other => panic!("unexpected cell {other:?}"),
    }
}

fn node(id: NodeId) -> String {
    format!("n{}", id.0)
}

fn int(i: i64) -> String {
    format!("{:?}", Value::Int(i))
}

/// `RETURN` of `slots`: a `Project` copying each into the slot after the last, as the consumer
/// projects into fresh slots.
fn ret<'t>(child: BoxedOp<'t>, slots: &[usize], width: usize) -> BoxedOp<'t> {
    let items = slots
        .iter()
        .enumerate()
        .map(|(i, &from)| {
            let copy: ProjectFn<'t> = Box::new(move |frame: &Frame| Ok(frame.get(from).clone()));
            (width + i, copy)
        })
        .collect();
    Box::new(Project::new(RETURN, child, items))
}

/// Materializes `ret(root, slots, width)` and renders every row; every charge is released after.
fn returned<R: QueryReadProduct>(
    view: &R,
    db: DatabaseId,
    ctx: &ExecCtx<'_, CollectProfile>,
    root: BoxedOp<'_>,
    slots: &[usize],
    width: usize,
) -> Result<Vec<Vec<String>>, TraverseError> {
    let outputs = (width..width + slots.len()).collect();
    let frame = Frame::new(width + slots.len(), 0);
    let root = ret(root, slots, width);
    let mat = MaterializeResults::from_product(MAT, root, view, db, outputs, frame);
    let batch = mat.into_batch(ctx)?;
    let rows = batch
        .rows()
        .iter()
        .map(|row| row.iter().map(render).collect());
    Ok(rows.collect())
}

fn ints(items: &[i64]) -> Value {
    Value::List(items.iter().map(|&i| Value::Int(i)).collect())
}

fn map(entries: &[(&str, Value)]) -> Value {
    let entries = entries.iter().map(|(k, v)| (k.to_string(), v.clone()));
    Value::Map(entries.collect())
}

fn rows_param(value: Value) -> HashMap<String, Value> {
    HashMap::from([("rows".to_string(), value)])
}

#[test]
fn leading_unwind_return() {
    over_db("unwind-leading", |db, _| {
        let view = db.snapshot_read().expect("snapshot");
        let scope = BTreeMap::new();
        let triple = map(&[("a", Value::Int(1)), ("b", Value::Null), ("c", ints(&[2]))]);
        let cases = [
            (ints(&[10, 20, 30]), vec![int(10), int(20), int(30)]),
            (Value::Null, vec![]),
            (ints(&[]), vec![]),
            (
                Value::Str("x".into()),
                vec![format!("{:?}", Value::Str("x".into()))],
            ),
            (triple.clone(), vec![format!("{triple:?}")]),
        ];
        for (value, want) in cases {
            let params = rows_param(value);
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(5);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let op = compile_unwind(false, UNWIND, None, &scope, &param("rows"), &params, 0);
            let got = returned(&view, db.database_id(), &ctx, op.expect("lowers"), &[0], 1);
            let want: Vec<Vec<String>> = want.into_iter().map(|cell| vec![cell]).collect();
            assert_eq!(got.expect("drive"), want);
            assert_eq!(profile.rows_for(UNWIND), want.len() as u64);
            assert_eq!(gov.in_use(), 0, "every charge released");
        }
    });
}

#[test]
fn post_with_unwind_repeats_per_row() {
    over_db("unwind-post-with", |db, graph| {
        let view = db.snapshot_read().expect("snapshot");
        let params = rows_param(ints(&[1, 2]));
        let scope = BTreeMap::from([("a".to_string(), 0)]);
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(5);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let scan: BoxedOp<'_> = Box::new(LabelScan::new(OpId(5), &view, ANCHOR, 0));
        let op = compile_unwind(true, UNWIND, Some(scan), &scope, &param("rows"), &params, 1);
        let got = returned(
            &view,
            db.database_id(),
            &ctx,
            op.expect("lowers"),
            &[0, 1],
            2,
        );
        let want: Vec<Vec<String>> = graph
            .anchors
            .iter()
            .flat_map(|&a| [1, 2].map(|i| vec![node(a), int(i)]))
            .collect();
        assert_eq!(want.len(), 6);
        assert_eq!(got.expect("drive"), want);
        assert_eq!(profile.rows_for(UNWIND), 6);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn nested_unwind_reads_the_outer_row() {
    over_db("unwind-nested", |db, _| {
        let view = db.snapshot_read().expect("snapshot");
        let rows = Value::List(vec![
            map(&[("items", ints(&[1, 2]))]),
            map(&[("items", ints(&[9]))]),
        ]);
        let params = rows_param(rows);
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(5);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let outer_scope = BTreeMap::new();
        let outer = compile_unwind(
            false,
            UNWIND,
            None,
            &outer_scope,
            &param("rows"),
            &params,
            0,
        );
        // `WITH r`: `r` is the outer generator's slot.
        let scope = BTreeMap::from([("r".to_string(), 0)]);
        let inner = compile_unwind(
            false,
            INNER,
            Some(outer.expect("lowers")),
            &scope,
            &field("r", "items"),
            &params,
            1,
        );
        let got = returned(
            &view,
            db.database_id(),
            &ctx,
            inner.expect("lowers"),
            &[1],
            2,
        );
        assert_eq!(got.expect("drive"), [[int(1)], [int(2)], [int(9)]]);
        assert_eq!(profile.rows_for(UNWIND), 2);
        assert_eq!(profile.rows_for(INNER), 3);
        assert_eq!(gov.in_use(), 0);
    });
}

/// R16's correlated seek (`BoundValueAnchorSource::OtherField`, `execute.rs:242-249`): `field` of
/// the map value in `from`, non-null, sought among `PERSON`s by `key`. The `grax_index` seek is out
/// of reach (J-5), so the real label cursor answers, keeping equal keys (`total_cmp`, as `:278`).
fn field_seek<'t, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    from: usize,
    field: &'static str,
) -> AppliedSeekFn<'t, CollectProfile> {
    Box::new(move |frame, ctx: &ExecCtx<'_, CollectProfile>| {
        let value = match frame.get(from) {
            EvalCell::Value(Value::Map(values)) => values.get(field).cloned(),
            _ => None,
        };
        let Some(value) = value.filter(|v| !matches!(v, Value::Null)) else {
            return Ok(Box::new(std::iter::empty()) as Box<dyn Iterator<Item = _>>);
        };
        let cursor = view.label_cursor(PERSON.get(), Some(ctx.governor))?;
        let hits = cursor.filter_map(move |r| {
            let id = match r {
                Ok(id) => NodeId(id),
                Err(e) => return Some(Err(TraverseError::from(e))),
            };
            match view.node(id, db) {
                Ok(Some(node)) => {
                    let key = node.props.get(&KEY).map(|k| total_cmp(k, &value));
                    (key == Some(Ordering::Equal)).then_some(Ok(id))
                }
                Ok(None) => None,
                Err(e) => Some(Err(TraverseError::from(e))),
            }
        });
        Ok(Box::new(hits) as Box<dyn Iterator<Item = _>>)
    })
}

#[test]
fn the_r16_read_shape_yields_the_full_product() {
    over_db("unwind-r16", |db, graph| {
        let view = db.snapshot_read().expect("snapshot");
        let id = db.database_id();
        let row = |s: i64, d: i64| map(&[("s", Value::Int(s)), ("d", Value::Int(d))]);
        let params = rows_param(Value::List(vec![row(1, 2), row(2, 1)]));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(5);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let scope = BTreeMap::new();
        let unwind = compile_unwind(false, UNWIND, None, &scope, &param("rows"), &params, 0);
        let inner: BoxedOp<'_> = Box::new(ApplySeek::new(
            INNER,
            unwind.expect("lowers"),
            1,
            field_seek(&view, id, 0, "s"),
            None,
        ));
        let outer: BoxedOp<'_> = Box::new(ApplySeek::new(
            OUTER,
            inner,
            2,
            field_seek(&view, id, 0, "d"),
            None,
        ));
        let got = returned(&view, id, &ctx, outer, &[0, 1, 2], 3);
        let (ones, twos) = graph.persons.split_at(2);
        let mut want = Vec::new();
        for (r, left, right) in [(row(1, 2), ones, twos), (row(2, 1), twos, ones)] {
            for &a in left {
                for &b in right {
                    want.push(vec![format!("{r:?}"), node(a), node(b)]);
                }
            }
        }
        assert_eq!(want.len(), 12);
        assert_eq!(got.expect("drive"), want);
        assert_eq!(profile.rows_for(UNWIND), 2);
        assert_eq!(profile.rows_for(INNER), 5);
        assert_eq!(profile.rows_for(OUTER), 12);
        assert_eq!(gov.in_use(), 0);
    });
}

// ---- `control_test` (gated) ------------------------------------------------------------------

#[cfg(feature = "control-test")]
#[derive(Clone, Copy, Debug)]
enum Trip {
    Cancel,
    Deadline,
    Both,
}

/// `phase6b_slice4d.rs:1781-1818`: a counting hook that arms `trip` at its first call, over
/// `UNWIND $rows AS r RETURN r`; the terminal and the hook's call count.
#[cfg(feature = "control-test")]
fn armed(trip: Trip) -> (Result<Vec<Vec<String>>, TraverseError>, usize) {
    use std::cell::Cell;
    use std::rc::Rc;

    use grax_core::{CancellationToken, Deadline};

    let _reset = control_test::ResetGuard::new();
    let checkpoints = Rc::new(Cell::new(0usize));
    let observed = Rc::clone(&checkpoints);
    let token = CancellationToken::new();
    let armed_token = token.clone();
    control_test::set_on_mutation(Some(Box::new(move || {
        let next = observed.get() + 1;
        observed.set(next);
        if next == 1 {
            if matches!(trip, Trip::Cancel | Trip::Both) {
                armed_token.cancel();
            }
            if matches!(trip, Trip::Deadline | Trip::Both) {
                control_test::set_deadline_forced(true);
            }
        }
    })));
    let mut outcome = None;
    over_db("unwind-armed", |db, _| {
        let view = db.snapshot_read().expect("snapshot");
        let params = rows_param(ints(&[1, 2, 3]));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(5);
        let mut ctx = ExecCtx::new(&profile, &gov, Caps::default());
        if matches!(trip, Trip::Cancel | Trip::Both) {
            ctx = ctx.with_cancel(token.clone());
        }
        if matches!(trip, Trip::Deadline | Trip::Both) {
            ctx = ctx.with_deadline(Deadline::after(std::time::Duration::from_secs(3600)));
        }
        let scope = BTreeMap::new();
        let op = compile_unwind(false, UNWIND, None, &scope, &param("rows"), &params, 0);
        outcome = Some(returned(
            &view,
            db.database_id(),
            &ctx,
            op.expect("lowers"),
            &[0],
            1,
        ));
        assert_eq!(gov.in_use(), 0, "every charge released");
    });
    (outcome.expect("driven"), checkpoints.get())
}

#[cfg(feature = "control-test")]
#[test]
fn armed_control_trips_once_per_unwind() {
    for trip in [Trip::Cancel, Trip::Deadline, Trip::Both] {
        let (terminal, checkpoints) = armed(trip);
        assert_eq!(checkpoints, 1, "{trip:?}");
        match trip {
            Trip::Deadline => assert!(matches!(terminal, Err(TraverseError::DeadlineExceeded))),
            Trip::Cancel | Trip::Both => assert!(matches!(terminal, Err(TraverseError::Cancelled))),
        }
    }

    // `:897`, `:1042`: the consumer calls `on_mutation()` itself.
    let calls = std::rc::Rc::new(std::cell::Cell::new(0));
    {
        let _reset = control_test::ResetGuard::new();
        let seen = std::rc::Rc::clone(&calls);
        control_test::set_on_mutation(Some(Box::new(move || seen.set(seen.get() + 1))));
        control_test::on_mutation();
        assert_eq!(calls.get(), 1);
    }
    control_test::on_mutation();
    assert_eq!(calls.get(), 1, "the guard removed the hook");
}

/// `lower_unwind`'s computed sources: a written list, whose items come one closure call each, and
/// any other expression.
#[test]
fn computed_sources_take_the_consumer_shapes() {
    let governor = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &governor, Caps::default());
    let params = HashMap::new();
    fn made<'row>(admit: Admit<'_, 'row>, value: i64) -> Result<Admitted<'row>, TraverseError> {
        admit.admit(ListItem::Made(EvalCell::Value(Value::Int(value))))
    }
    let item: ItemFn<'_> = Box::new(|index, _: &Frame, admit| made(admit, index as i64));
    let value: ProjectFn<'_> = Box::new(|_: &Frame| Ok(EvalCell::Value(Value::Int(7))));
    for (source, want) in [
        (UnwindExpr::List { len: 2, item }, vec![0, 1]),
        (UnwindExpr::Value(value), vec![7]),
    ] {
        let op = ApplyUnwind::computed(OpId(1), None, source, &params, 1);
        assert_eq!(drive(Box::new(op), &ctx), want);
    }
}
