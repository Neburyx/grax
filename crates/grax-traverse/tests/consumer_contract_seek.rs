//! The applied-seek surface (inventory §1e, the `ApplySeek` and `AppliedSeekFn` rows).
//!
//! `execute.rs:42` imports both names. The consumer types each seek closure as `AppliedSeekFn<'t,
//! P>` in the form `move |frame, ctx: &ExecCtx<'_, P>| ...`, returning `Ok(Box::new(iter) as
//! Box<dyn Iterator<Item = _>>)` (`execute.rs:3331-3335`), and boxes `ApplySeek::new(id, child,
//! to_slot, seek, residual)` under `maybe_timed` (`execute.rs:3001-3018`).
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! operator's own tests.
//!
//! The flows at the end mirror `compile_applied_seek` (`execute.rs:3212-3358`: the label, all-nodes
//! and provably-empty seeks, and a correlated seek reading the driving row through a stand-in for
//! the `grax_index` seek and its error mapping, `:224-229`), `residual_keep` (`:3616-3645`) and the
//! `PhysicalOp::ApplySeek` arm, timed and untimed. They run over a real database: a cross product
//! keeping duplicates and self-pairs (`phase6c_slice1.rs:391-503`), two stacked correlated applies
//! giving 2 × 2 × 3 = 12 rows (`phase6b_slice3.rs:1049-1205`), and the cross product over a
//! `LocalRead` view of a `WriteTxn`, pending nodes included.

use std::cmp::Ordering;

use grax_core::cmp::{pred_eq, total_cmp, Trilean};
use grax_core::{DatabaseId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, Value};
use grax_storage::{Database, QueryReadProduct, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    AppliedSeekFn, ApplySeek, Caps, CollectProfile, EvalCell, ExecCtx, Frame, LabelScan, OpId,
    Operator, Predicate, ProfileSink, SingleRow, Timed, TraverseError,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `execute.rs:3331-3335`: a seek closure in the consumer's form, passing `Some(ctx.governor)`.
fn seek<'t, P: ProfileSink + 't>(ids: &'t [u64]) -> AppliedSeekFn<'t, P> {
    Box::new(move |_frame, ctx: &ExecCtx<'_, P>| {
        let _governor: Option<&MemoryGovernor> = Some(ctx.governor);
        let iter = ids.iter().map(|&id| Ok::<_, TraverseError>(NodeId(id)));
        Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
    })
}

/// `execute.rs:3001-3018`: `ApplySeek::new` boxed, optionally under `Timed`.
fn apply_seek<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    to_slot: usize,
    seek: AppliedSeekFn<'t, P>,
    residual: Option<Predicate<'t>>,
) -> BoxedOp<'t, P> {
    let op: BoxedOp<'t, P> = Box::new(ApplySeek::new(id, child, to_slot, seek, residual));
    if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    }
}

#[test]
fn applied_seek_shapes() {
    let ids = [7, 8];
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let keep_eight: Predicate<'_> = Box::new(|frame| Ok(frame.node_at(1)? == NodeId(8)));
        for (residual, want) in [(None, vec![7, 8]), (Some(keep_eight), vec![8])] {
            let child: BoxedOp<'_, _> = Box::new(SingleRow::new(OpId(0)));
            let mut op = apply_seek(timed, OpId(1), child, 1, seek(&ids), residual);
            let mut frame = Frame::new(2, 0);
            let mut got = Vec::new();
            while op.next(&mut frame, &ctx).expect("row") {
                got.push(frame.node_at(1).expect("applied").0);
            }
            assert_eq!(got, want);
        }
        assert_eq!(profile.rows_for(OpId(1)), 3);
        assert_eq!(gov.in_use(), 0);
    }
}

// ---- `compile_applied_seek` and its flows ---------------------------------------------------

/// Stand-in for `grax_index::IndexError`, out of reach under J-5 (as in `consumer_contract_core`).
enum IndexStandIn {
    Storage(StorageError),
    Encoding,
}

/// `execute.rs:224-229`.
fn index_error_to_traverse(e: IndexStandIn) -> TraverseError {
    match e {
        IndexStandIn::Storage(s) => TraverseError::Storage(s),
        IndexStandIn::Encoding => TraverseError::Dangling("index"),
    }
}

/// Stand-in for a prepared equality seek on `(label, key)`, answered from the label cursor and each
/// candidate's properties; a `corrupt` one fails to open, as a damaged index would.
#[derive(Clone, Copy)]
struct KeySeek {
    label: LabelId,
    key: PropKeyId,
    corrupt: bool,
}

type IndexIter<'r> = Box<dyn Iterator<Item = Result<NodeId, IndexStandIn>> + 'r>;

impl KeySeek {
    fn open<'r, R: QueryReadProduct>(
        self,
        view: &'r R,
        db: DatabaseId,
        value: Value,
        governor: Option<&MemoryGovernor>,
    ) -> Result<IndexIter<'r>, IndexStandIn> {
        if self.corrupt {
            return Err(IndexStandIn::Encoding);
        }
        let cursor = view
            .label_cursor(self.label.get(), governor)
            .map_err(IndexStandIn::Storage)?;
        let hits = cursor.filter_map(move |r| {
            let id = match r {
                Ok(id) => NodeId(id),
                Err(e) => return Some(Err(IndexStandIn::Storage(e))),
            };
            match view.node(id, db) {
                Ok(Some(node)) => {
                    let hit = node.props.get(&self.key).map(|v| total_cmp(v, &value));
                    (hit == Some(Ordering::Equal)).then_some(Ok(id))
                }
                Ok(None) => None,
                Err(e) => Some(Err(IndexStandIn::Storage(e))),
            }
        });
        Ok(Box::new(hits))
    }
}

/// `execute.rs:250-263` for one node-property source: the driving node's property, `None` when the
/// slot holds no node or the property is missing or `NULL`.
fn correlated_value<R: QueryReadProduct>(
    view: &R,
    db: DatabaseId,
    frame: &Frame,
    slot: usize,
    key: PropKeyId,
) -> Result<Option<Value>, TraverseError> {
    let EvalCell::NodeRef(id) = frame.get(slot) else {
        return Ok(None);
    };
    let node = view.node(*id, db)?.ok_or(TraverseError::Dangling("node"))?;
    let value = node.props.get(&key).cloned();
    Ok(value.filter(|value| !matches!(value, Value::Null)))
}

/// The applied anchor's seed scan, as physical lowering chose it.
#[derive(Clone)]
enum Shape {
    /// `PhysicalOp::LabelScan` (`execute.rs:3321-3337`).
    Label(LabelId),
    /// `PhysicalOp::AllNodesScan` (`:3339-3353`).
    AllNodes,
    /// A resolved `IndexSeekScan` that is `ProvablyEmpty` (`:3309-3311`).
    Empty,
    /// A correlated `IndexSeekScan` (`:3233-3287`): `index` sought with the driving node's `on`.
    Correlated {
        from: usize,
        on: PropKeyId,
        index: KeySeek,
    },
}

/// The residual checks of `execute.rs:3633-3643` (the evaluator-backed ones are not mirrored).
#[derive(Clone)]
enum Check {
    Label {
        slot: usize,
        label: LabelId,
    },
    NodeProp {
        slot: usize,
        prop: PropKeyId,
        value: Value,
    },
}

/// The `applied` operand of `PhysicalOp::ApplySeek`: its shape, slot and residual checks.
struct AppliedScan {
    shape: Shape,
    slot: usize,
    checks: Vec<Check>,
}

/// `execute.rs:3212-3358`: the target slot, the per-row seek closure and the residual checks.
fn compile_applied_seek<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    applied: AppliedScan,
) -> (usize, AppliedSeekFn<'t, P>, Vec<Check>) {
    let seek: AppliedSeekFn<'t, P> = match applied.shape {
        Shape::Label(label) => Box::new(move |_frame, ctx: &ExecCtx<'_, P>| {
            let cursor = view.label_cursor(label.get(), Some(ctx.governor))?;
            let iter = cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
            Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
        }),
        Shape::AllNodes => Box::new(move |_frame, ctx: &ExecCtx<'_, P>| {
            let cursor = view.all_nodes_cursor(Some(ctx.governor))?;
            let iter = cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
            Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
        }),
        Shape::Empty => Box::new(|_frame, _ctx: &ExecCtx<'_, P>| {
            Ok(Box::new(std::iter::empty()) as Box<dyn Iterator<Item = _>>)
        }),
        Shape::Correlated { from, on, index } => Box::new(move |frame, ctx: &ExecCtx<'_, P>| {
            let Some(value) = correlated_value(view, db, frame, from, on)? else {
                return Ok(Box::new(std::iter::empty()) as Box<dyn Iterator<Item = _>>);
            };
            let cursor = index
                .open(view, db, value, Some(ctx.governor))
                .map_err(index_error_to_traverse)?;
            let iter = cursor.map(|r| r.map_err(index_error_to_traverse));
            Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
        }),
    };
    (applied.slot, seek, applied.checks)
}

/// `execute.rs:3616-3645`: every check must hold, each reading the node through `view`; a property
/// matches as `prop_matches` does for a literal (`:4351-4359`).
fn residual_keep<'t, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    checks: Vec<Check>,
) -> Predicate<'t> {
    Box::new(move |frame: &Frame| -> Result<bool, TraverseError> {
        for c in &checks {
            let ok = match c {
                Check::Label { slot, label } => {
                    let id = frame.node_at(*slot)?;
                    let snap = view.node(id, db)?.ok_or(TraverseError::Dangling("node"))?;
                    snap.labels.contains(label)
                }
                Check::NodeProp { slot, prop, value } => {
                    let id = frame.node_at(*slot)?;
                    let snap = view.node(id, db)?.ok_or(TraverseError::Dangling("node"))?;
                    let actual = snap.props.get(prop).cloned().unwrap_or(Value::Null);
                    pred_eq(&actual, value) == Trilean::True
                }
            };
            if !ok {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

/// `execute.rs:3004-3018`: the `PhysicalOp::ApplySeek` arm.
fn compile_apply<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    applied: AppliedScan,
) -> BoxedOp<'t, P> {
    let (to_slot, seek, checks) = compile_applied_seek(view, db, applied);
    let residual = if checks.is_empty() {
        None
    } else {
        Some(residual_keep(view, db, checks))
    };
    apply_seek(timed, id, child, to_slot, seek, residual)
}

const PERSON: LabelId = LabelId(1);
const DRIVER: LabelId = LabelId(2);
const KEY: PropKeyId = PropKeyId(0);
const LEFT: PropKeyId = PropKeyId(1);
const RIGHT: PropKeyId = PropKeyId(2);
const SCAN: OpId = OpId(0);
const APPLY: OpId = OpId(1);
const INNER: OpId = OpId(2);

/// Persons with `key` 1, 1, 2, 2, 2, then drivers `d0`, `d1` (`left` 1, `right` 2) and `d2`
/// (`right` 2, no `left`). Every driver also has `key` 1, so an all-nodes seek on `key` finds it.
struct Graph {
    persons: Vec<NodeId>,
    drivers: Vec<NodeId>,
}

fn over_graph(label: &str, body: impl FnOnce(&Database, &Graph)) {
    let target = TemporaryDatabaseTarget::reserve(label).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let node = |label: LabelId, props: &[(PropKeyId, i64)]| -> NodeId {
        let props: PropMap = props.iter().map(|&(k, v)| (k, Value::Int(v))).collect();
        db.create_node(vec![label], props).expect("node")
    };
    let persons = [1, 1, 2, 2, 2].map(|k| node(PERSON, &[(KEY, k)])).to_vec();
    let drivers = vec![
        node(DRIVER, &[(KEY, 1), (LEFT, 1), (RIGHT, 2)]),
        node(DRIVER, &[(KEY, 1), (LEFT, 1), (RIGHT, 2)]),
        node(DRIVER, &[(KEY, 1), (RIGHT, 2)]),
    ];
    body(db, &Graph { persons, drivers });
}

/// Drives `op` to its end; each row is the node in every slot.
fn drive<P: ProfileSink>(
    op: &mut BoxedOp<'_, P>,
    ctx: &ExecCtx<'_, P>,
    slots: usize,
) -> Result<Vec<Vec<NodeId>>, TraverseError> {
    let mut frame = Frame::new(slots, 0);
    let mut rows = Vec::new();
    while op.next(&mut frame, ctx)? {
        rows.push(
            (0..slots)
                .map(|s| frame.node_at(s))
                .collect::<Result<_, _>>()?,
        );
    }
    Ok(rows)
}

/// Builds and drives the flow untimed and timed: each run yields `want`, records its rows against
/// `APPLY`, and releases every charge.
fn assert_flow<'t>(
    build: impl Fn(bool) -> BoxedOp<'t, CollectProfile>,
    slots: usize,
    want: &[Vec<NodeId>],
) {
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = build(timed);
        assert_eq!(drive(&mut op, &ctx, slots).expect("drive"), want);
        assert_eq!(profile.rows_for(APPLY), want.len() as u64);
        assert_eq!(gov.in_use(), 0, "every charge released");
    }
}

/// Every pair of `left` × `right`, in that order.
fn product(left: &[NodeId], right: &[NodeId]) -> Vec<Vec<NodeId>> {
    let pairs = left
        .iter()
        .flat_map(|&a| right.iter().map(move |&b| vec![a, b]));
    pairs.collect()
}

/// `MATCH (a:Person), (b)`: `b` sought by `shape` into slot 1 under `checks`, per driving person.
fn persons_apply<'t, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    shape: Shape,
    checks: Vec<Check>,
) -> impl Fn(bool) -> BoxedOp<'t, CollectProfile> {
    move |timed| {
        let scan = Box::new(LabelScan::new(SCAN, view, PERSON, 0));
        let applied = AppliedScan {
            shape: shape.clone(),
            slot: 1,
            checks: checks.clone(),
        };
        compile_apply(view, db, timed, APPLY, scan, applied)
    }
}

fn key_is_one() -> Check {
    Check::NodeProp {
        slot: 1,
        prop: KEY,
        value: Value::Int(1),
    }
}

#[test]
fn cross_product_flow_over_each_seek_shape() {
    over_graph("mirror-seek-product", |db, g| {
        let view = db.snapshot_read().expect("snapshot");
        let id = db.database_id();
        let by_label = Shape::Label(PERSON);
        // Duplicate keys and the self-pairs (p0, p0) and (p1, p1) are all kept.
        let want = product(&g.persons, &g.persons[..2]);
        let flow = persons_apply(&view, id, by_label.clone(), vec![key_is_one()]);
        assert_flow(flow, 2, &want);
        // Over every node the drivers, `key` 1 too, are sought as well.
        let ones = [&g.persons[..2], &g.drivers[..]].concat();
        let flow = persons_apply(&view, id, Shape::AllNodes, vec![key_is_one()]);
        assert_flow(flow, 2, &product(&g.persons, &ones));
        // `(b:Person:Driver)`: the residual label rejects every candidate.
        let driver = Check::Label {
            slot: 1,
            label: DRIVER,
        };
        let flow = persons_apply(&view, id, by_label.clone(), vec![driver]);
        assert_flow(flow, 2, &[]);
        // `{left: null}` is `Unknown` under `pred_eq`, never a match, the missing `left` included.
        let null = Check::NodeProp {
            slot: 1,
            prop: LEFT,
            value: Value::Null,
        };
        let flow = persons_apply(&view, id, by_label.clone(), vec![null]);
        assert_flow(flow, 2, &[]);
        let every = product(&g.persons, &g.persons);
        assert_flow(persons_apply(&view, id, by_label, Vec::new()), 2, &every);
        assert_flow(persons_apply(&view, id, Shape::Empty, Vec::new()), 2, &[]);
    });
}

#[test]
fn stacked_correlated_applies_yield_the_full_product() {
    over_graph("mirror-seek-stacked", |db, g| {
        let view = db.snapshot_read().expect("snapshot");
        let id = db.database_id();
        let seek_on = |on, corrupt| Shape::Correlated {
            from: 0,
            on,
            index: KeySeek {
                label: PERSON,
                key: KEY,
                corrupt,
            },
        };
        let build = |timed, corrupt| {
            let scan = Box::new(LabelScan::new(SCAN, &view, DRIVER, 0));
            let left = AppliedScan {
                shape: seek_on(LEFT, false),
                slot: 1,
                checks: Vec::new(),
            };
            let inner = compile_apply(&view, id, timed, INNER, scan, left);
            let right = AppliedScan {
                shape: seek_on(RIGHT, corrupt),
                slot: 2,
                checks: Vec::new(),
            };
            compile_apply(&view, id, timed, APPLY, inner, right)
        };
        // (d0, d1) × key 1 (p0, p1) × key 2 (p2, p3, p4). d2 has no `left`: its row yields none.
        let mut want = Vec::new();
        for &d in &g.drivers[..2] {
            for &a in &g.persons[..2] {
                want.extend(g.persons[2..].iter().map(|&b| vec![d, a, b]));
            }
        }
        assert_eq!(want.len(), 12);
        assert_flow(|timed| build(timed, false), 3, &want);
        // A driving slot that holds no node gives an empty leg, not an error.
        let unbound = |timed| {
            let applied = AppliedScan {
                shape: seek_on(LEFT, false),
                slot: 1,
                checks: Vec::new(),
            };
            compile_apply(
                &view,
                id,
                timed,
                APPLY,
                Box::new(SingleRow::new(SCAN)),
                applied,
            )
        };
        assert_flow(unbound, 2, &[]);

        let profile = CollectProfile::new(3);
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        drive(&mut build(false, false), &ctx, 3).expect("drive");
        assert_eq!(profile.rows_for(INNER), 4);
        // A damaged index surfaces through both operators as the consumer maps it.
        let err = drive(&mut build(true, true), &ctx, 3).expect_err("corrupt index");
        assert!(matches!(err, TraverseError::Dangling("index")), "{err:?}");
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn the_flow_over_a_local_read_sees_pending_nodes() {
    over_graph("mirror-seek-local", |db, g| {
        let id = db.database_id();
        let w = db.begin_write().expect("begin write");
        {
            let local = w.local_read();
            let want = product(&g.persons, &g.persons[..2]);
            let flow = persons_apply(&local, id, Shape::Label(PERSON), vec![key_is_one()]);
            assert_flow(flow, 2, &want);
        }
        let props = PropMap::from([(KEY, Value::Int(1))]);
        let pending = w.create_node(vec![PERSON], props).expect("pending");
        let local = w.local_read();
        let mut persons = g.persons.clone();
        persons.push(pending);
        let want = product(&persons, &[persons[0], persons[1], pending]);
        let flow = persons_apply(&local, id, Shape::Label(PERSON), vec![key_is_one()]);
        assert_flow(flow, 2, &want);
    });
}
