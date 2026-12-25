//! The write surface: `SET` (the `SetProp` and `SetItemSpec` rows), `REMOVE` (the
//! `Remove` and `RemoveItemSpec` rows) and `DELETE` (the `Delete` row).
//!
//! `execute.rs:47` imports both names. `compile_set` (`execute.rs:4093-4119`) takes the write and
//! the write's local read view (`LR: LocalTraversalReadProduct` and nothing more, `:2665-2671`),
//! boxes `SetProp::new(id, eager, items, write, local_read, db)` over an input-side `Eager`, inside
//! an output-side `Eager`; `compile_set_item` (`:4121-4151`) builds `SetItemSpec<'t>`'s four
//! variants with every field named.
//!
//! `execute.rs:46` imports both `REMOVE` names. `compile_remove` (`:4153-4190`) takes the write,
//! fetches and discards the local read, builds the lifetime-free `RemoveItemSpec`'s two variants
//! and boxes `Remove::new(id, eager, items, write)` between the same two `Eager`s.
//!
//! `execute.rs:43` imports `Delete`. `compile_delete` (`:4192-4226`) takes the write, fetches and
//! discards the local read, compiles every item to a plain `ProjectFn` and boxes
//! `Delete::new(id, child, detach, items, write)` with no `Eager` on either side.
//!
//! A missing member, bound, lifetime or signature is a compile error here; behaviour is proven by
//! the operators' own tests (`tests/setprop_local.rs`, `src/remove.rs`, `src/delete.rs`).
//!
//! The rest mirrors the compile path at the consumer's own text: the `PhysicalPlan::SetProp`,
//! `Remove` and `Delete` arms (`execute.rs:2844-2858`), `compile_set` (`:4093-4119`),
//! `compile_set_item` (`:4121-4151`), `compile_remove` (`:4153-4190`) and `compile_delete`
//! (`:4192-4226`), over stand-ins for the bound clauses and the compiler (`maybe_timed`,
//! `:2771-2777`; `write_txn`/`local_read`, `:3902-3912`; the resolvers, `:3926-3987`). Its legs
//! drive every `SET` and `REMOVE` form and `DELETE` with and without `DETACH`, timed and untimed,
//! over a real write transaction, and the refusals when the write or its read view is missing. Not
//! mirrored: the resolvers' `Known` arms, and the evaluator behind `project_fn` (V1's), here cut to
//! a literal, a variable read and a node property read through the write's read view.
//!
//! The flow tests then run the consumer's `SET`, `REMOVE` and `DELETE` statements through that
//! compile path over real databases, each committed or rolled back and then reopened (each flow
//! cites its consumer test). A `MATCH` is the input given compiled (`NodesByIds`, or an `Expand`
//! over the write's own read view); an `UNWIND … CREATE` prefix is built by hand from the root's
//! `ApplyUnwind` and `Create`.

use std::collections::HashMap;
use std::time::Duration;

use grax_core::{
    CancellationToken, DatabaseId, Deadline, Direction, EdgeId, LabelId, MemoryGovernor, NodeId,
    NodeSnapshot, PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, LocalRead, LocalTraversalReadProduct, WriteLimits, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{
    map_write_error, AfterWrites, ApplyUnwind, Caps, CollectProfile, Create, CreateNodeSpec,
    Delete, Eager, EvalCell, ExecCtx, Expand, Frame, Limit, NoProfile, NodesByIds, OpId, Operator,
    ProfileSink, ProjectFn, Remove, RemoveItemSpec, SetItemSpec, SetProp, SingleRow, Skip, Timed,
    TraverseError, UnwindSource, WriteClause,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `Compiler::write_clause` and the root of `compile_query_product`.
fn compile_after_writes<'t, P: ProfileSink + 't>(
    writes: &mut Vec<WriteClause<'t, P>>,
    op: BoxedOp<'t, P>,
) -> BoxedOp<'t, P> {
    let write = WriteClause::new(op);
    writes.push(write.clone());
    let root: BoxedOp<'t, P> = Box::new(write);
    Box::new(AfterWrites::new(std::mem::take(writes), root))
}

#[test]
fn after_writes_value_position() {
    let mut writes = Vec::new();
    let _root: BoxedOp<'_, NoProfile> =
        compile_after_writes(&mut writes, Box::new(SingleRow::new(OpId(0))));
    assert!(writes.is_empty());
}

fn int<'t>(i: i64) -> ProjectFn<'t> {
    Box::new(move |_| Ok(EvalCell::Value(Value::Int(i))))
}

/// `compile_set` for `SET a.k0 = 1, a:L1, a = {k1: 2}, a += {k2: 3}`: slot `a` 0.
fn compile_set<'t, P: ProfileSink + 't, LR: LocalTraversalReadProduct>(
    child: BoxedOp<'t, P>,
    write: &'t WriteTxn<'t>,
    local_read: &'t LR,
    db: DatabaseId,
) -> BoxedOp<'t, P> {
    let eager: BoxedOp<'t, P> = Box::new(Eager::new(OpId(1), child));
    let items: Vec<SetItemSpec<'t>> = vec![
        SetItemSpec::Property {
            slot: 0,
            key: PropKeyId(0),
            value: int(1),
        },
        SetItemSpec::Label {
            slot: 0,
            labels: vec![LabelId(1)],
        },
        SetItemSpec::Replace {
            slot: 0,
            props: vec![(PropKeyId(1), int(2))],
        },
        SetItemSpec::Merge {
            slot: 0,
            props: vec![(PropKeyId(2), int(3))],
        },
    ];
    let set: BoxedOp<'t, P> = Box::new(SetProp::new(OpId(2), eager, items, write, local_read, db));
    Box::new(Eager::new(OpId(3), set))
}

#[test]
fn set_value_position() {
    let target = TemporaryDatabaseTarget::reserve("contract-set").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let db = owned.handle();
    let seeded = PropMap::from([(PropKeyId(0), Value::Int(9))]);
    let a = db.create_node(vec![LabelId(0)], seeded.clone()).expect("a");
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let child = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
        let mut op = compile_set(child, &write, &local, db.database_id());
        let mut frame = Frame::new(1, 0);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        drop(op);
        assert_eq!(profile.rows_for(OpId(2)), 1);
        let pending = local.node(a, db.database_id()).expect("read").expect("a");
        assert_eq!(pending.labels, [LabelId(0), LabelId(1)]);
        let expected =
            PropMap::from([(PropKeyId(1), Value::Int(2)), (PropKeyId(2), Value::Int(3))]);
        assert_eq!(format!("{:?}", pending.props), format!("{expected:?}"));
    }
    write.rollback();
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    let after = owned.handle().node(a).expect("read").expect("a");
    assert_eq!(after.labels, [LabelId(0)], "rolled back");
    assert_eq!(format!("{:?}", after.props), format!("{seeded:?}"));
}

/// `compile_remove` for `REMOVE a.k0, a:L1:L2`: slot `a` 0.
fn compile_remove<'t, P: ProfileSink + 't>(
    child: BoxedOp<'t, P>,
    write: &'t WriteTxn<'t>,
) -> BoxedOp<'t, P> {
    let eager: BoxedOp<'t, P> = Box::new(Eager::new(OpId(1), child));
    let items: Vec<RemoveItemSpec> = vec![
        RemoveItemSpec::Property {
            slot: 0,
            key: PropKeyId(0),
        },
        RemoveItemSpec::Label {
            slot: 0,
            labels: vec![LabelId(1), LabelId(2)],
        },
    ];
    let remove: BoxedOp<'t, P> = Box::new(Remove::new(OpId(2), eager, items, write));
    Box::new(Eager::new(OpId(3), remove))
}

#[test]
fn remove_value_position() {
    let target = TemporaryDatabaseTarget::reserve("contract-remove").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let db = owned.handle();
    let seeded = PropMap::from([(PropKeyId(0), Value::Int(9)), (PropKeyId(1), Value::Int(8))]);
    let labels = vec![LabelId(0), LabelId(1), LabelId(2)];
    let a = db.create_node(labels.clone(), seeded.clone()).expect("a");
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let write = db.begin_write().expect("write");
    let child = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
    let mut op = compile_remove(child, &write);
    let mut frame = Frame::new(1, 0);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    drop(op);
    assert_eq!(profile.rows_for(OpId(2)), 1);
    {
        let local = write.local_read();
        let pending = local.node(a, db.database_id()).expect("read").expect("a");
        assert_eq!(pending.labels, [LabelId(0)]);
        let expected = PropMap::from([(PropKeyId(1), Value::Int(8))]);
        assert_eq!(format!("{:?}", pending.props), format!("{expected:?}"));
    }
    write.rollback();
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    let after = owned.handle().node(a).expect("read").expect("a");
    assert_eq!(after.labels, labels, "rolled back");
    assert_eq!(format!("{:?}", after.props), format!("{seeded:?}"));
}

/// `compile_delete` for `DETACH DELETE a` (`detach` from the clause): slot `a` 0.
fn compile_delete<'t, P: ProfileSink + 't>(
    child: BoxedOp<'t, P>,
    write: &'t WriteTxn<'t>,
    detach: bool,
) -> BoxedOp<'t, P> {
    let items: Vec<ProjectFn<'t>> = vec![Box::new(|frame: &Frame| Ok(frame.get(0).clone()))];
    Box::new(Delete::new(OpId(1), child, detach, items, write))
}

#[test]
fn delete_value_position() {
    let target = TemporaryDatabaseTarget::reserve("contract-delete").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("a");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("b");
    let r = db
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("r");
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let write = db.begin_write().expect("write");
    let child = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
    let mut op = compile_delete(child, &write, true);
    let mut frame = Frame::new(1, 0);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    drop(op);
    assert_eq!(profile.rows_for(OpId(1)), 1);
    {
        let local = write.local_read();
        let id = db.database_id();
        assert!(local.node(a, id).expect("read").is_none(), "a detached");
        assert!(local.edge(r, id).expect("read").is_none(), "with its edge");
        assert!(local.node(b, id).expect("read").is_some());
    }
    write.rollback();
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    let after = owned.handle();
    assert!(after.node(a).expect("read").is_some(), "rolled back");
    assert!(after.edge(r).expect("read").is_some(), "rolled back");
}

// ---- the write arms (`execute.rs:2844-2858`, `:4087-4226`) ------------------------------------

/// `ast::Expr`, cut to what the legs and flows write: a literal, a variable read, and a node's
/// property.
#[derive(Clone)]
enum Expr {
    Int(i64),
    Slot(usize),
    Prop(usize, PropKeyId),
}

/// `bind.rs:319-377`, cut to what the compile steps read: a name stands for an `Unknown` label or
/// key (interned when resolved).
enum BoundSetItem {
    Property {
        slot: usize,
        key: &'static str,
        value: Expr,
    },
    Label {
        slot: usize,
        labels: Vec<&'static str>,
    },
    ReplaceProperties {
        slot: usize,
        props: Vec<(&'static str, Expr)>,
    },
    MergeProperties {
        slot: usize,
        props: Vec<(&'static str, Expr)>,
    },
}

struct BoundSetClause {
    items: Vec<BoundSetItem>,
}

enum BoundRemoveItem {
    Property {
        slot: usize,
        key: &'static str,
    },
    Label {
        slot: usize,
        labels: Vec<&'static str>,
    },
}

struct BoundRemoveClause {
    items: Vec<BoundRemoveItem>,
}

struct BoundDeleteClause {
    detach: bool,
    items: Vec<Expr>,
}

/// The three write arms' plans, each input compiled already.
enum PhysicalPlan<'t, P> {
    SetProp {
        input: BoxedOp<'t, P>,
        clause: BoundSetClause,
    },
    Remove {
        input: BoxedOp<'t, P>,
        clause: BoundRemoveClause,
    },
    Delete {
        input: BoxedOp<'t, P>,
        clause: BoundDeleteClause,
    },
}

/// `ExecError`, cut to the arms the compile steps raise.
#[derive(Debug)]
enum ExecError {
    Unsupported(&'static str),
    Traverse(TraverseError),
}

impl From<TraverseError> for ExecError {
    fn from(e: TraverseError) -> Self {
        Self::Traverse(e)
    }
}

const EXECUTE_WRITE: &str = "a write statement must be executed via execute_write";

/// The compiler state the write steps read (`execute.rs:2665-2733`): the write transaction, its
/// read view, the database, the id counter with its node groups, and the timing flag.
struct Compiler<'t, LR> {
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    db: DatabaseId,
    next_id: u16,
    node_groups: Vec<Vec<OpId>>,
    timed: bool,
}

impl<'t, LR: LocalTraversalReadProduct> Compiler<'t, LR> {
    fn new(
        write: Option<&'t WriteTxn<'t>>,
        local_read: Option<&'t LR>,
        db: DatabaseId,
        timed: bool,
    ) -> Self {
        Self {
            write,
            local_read,
            db,
            // `OpId(0)` is the hand-built input's.
            next_id: 1,
            node_groups: Vec::new(),
            timed,
        }
    }

    /// `execute.rs:2742-2766`.
    fn begin_node(&mut self) -> usize {
        self.node_groups.push(Vec::new());
        self.node_groups.len() - 1
    }

    fn fresh_id_for(&mut self, group: usize) -> OpId {
        let id = OpId(self.next_id);
        self.next_id += 1;
        self.node_groups[group].push(id);
        id
    }

    /// `execute.rs:2771-2777`.
    fn maybe_timed<P: ProfileSink + 't>(&self, id: OpId, op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
        if self.timed {
            Box::new(Timed::new(id, op))
        } else {
            op
        }
    }

    /// `execute.rs:3902-3912`.
    fn write_txn(&self) -> Result<&'t WriteTxn<'t>, ExecError> {
        self.write.ok_or(ExecError::Unsupported(EXECUTE_WRITE))
    }

    fn local_read(&self) -> Result<&'t LR, ExecError> {
        self.local_read.ok_or(ExecError::Unsupported(EXECUTE_WRITE))
    }

    /// `execute.rs:3926-3937` and `:3961-3975`, the `Unknown` arms.
    fn resolve_label(&self, l: &str) -> Result<LabelId, ExecError> {
        Ok(self.write_txn()?.intern_label(l).map_err(map_write_error)?)
    }

    fn resolve_prop_key(&self, k: &str) -> Result<PropKeyId, ExecError> {
        Ok(self
            .write_txn()?
            .intern_propkey(k)
            .map_err(map_write_error)?)
    }

    /// `execute.rs:3979-3987`.
    fn compile_write_props(
        &mut self,
        props: &[(&str, Expr)],
    ) -> Result<Vec<(PropKeyId, ProjectFn<'t>)>, ExecError> {
        props
            .iter()
            .map(|(k, v)| Ok((self.resolve_prop_key(k)?, self.project_fn(v.clone()))))
            .collect()
    }

    /// `execute.rs:3731-3746`, over the cut `Expr`; a property is read through the write's read
    /// view.
    fn project_fn(&self, expr: Expr) -> ProjectFn<'t> {
        let (view, db) = (self.local_read, self.db);
        Box::new(move |frame: &Frame| match &expr {
            Expr::Int(i) => Ok(EvalCell::Value(Value::Int(*i))),
            Expr::Slot(s) => Ok(frame.get(*s).clone()),
            Expr::Prop(s, key) => {
                let node = view.expect("a write").node(frame.node_at(*s)?, db)?;
                Ok(EvalCell::Value(node.expect("a node").props[key].clone()))
            }
        })
    }

    /// The `PhysicalPlan::SetProp`, `Remove` and `Delete` arms (`execute.rs:2844-2858`); each
    /// `self.compile_plan(input)?` is the input given compiled.
    fn compile_plan<P: ProfileSink + 't>(
        &mut self,
        plan: PhysicalPlan<'t, P>,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        match plan {
            PhysicalPlan::SetProp { input, clause } => {
                let group = self.begin_node();
                self.compile_set(group, input, &clause)
            }
            PhysicalPlan::Remove { input, clause } => {
                let group = self.begin_node();
                self.compile_remove(group, input, &clause)
            }
            PhysicalPlan::Delete { input, clause } => {
                let group = self.begin_node();
                self.compile_delete(group, input, &clause)
            }
        }
    }

    /// `execute.rs:4093-4119`.
    fn compile_set<P: ProfileSink + 't>(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundSetClause,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let local_read = self.local_read()?;
        let db = self.db;
        let eager_id = self.fresh_id_for(group);
        let eager: BoxedOp<'t, P> =
            self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)));

        let items = clause
            .items
            .iter()
            .map(|item| self.compile_set_item(item))
            .collect::<Result<Vec<_>, _>>()?;

        let id = self.fresh_id_for(group);
        let set: BoxedOp<'t, P> = self.maybe_timed(
            id,
            Box::new(SetProp::new(id, eager, items, write, local_read, db)),
        );
        let out_id = self.fresh_id_for(group);
        Ok(self.maybe_timed(out_id, Box::new(Eager::new(out_id, set))))
    }

    /// `execute.rs:4121-4151`.
    fn compile_set_item(&mut self, item: &BoundSetItem) -> Result<SetItemSpec<'t>, ExecError> {
        Ok(match item {
            BoundSetItem::Property { slot, key, value } => SetItemSpec::Property {
                slot: *slot,
                key: self.resolve_prop_key(key)?,
                value: self.project_fn(value.clone()),
            },
            BoundSetItem::Label { slot, labels } => {
                let mut ids = Vec::with_capacity(labels.len());
                for l in labels {
                    ids.push(self.resolve_label(l)?);
                }
                SetItemSpec::Label {
                    slot: *slot,
                    labels: ids,
                }
            }
            BoundSetItem::ReplaceProperties { slot, props } => SetItemSpec::Replace {
                slot: *slot,
                props: self.compile_write_props(props)?,
            },
            BoundSetItem::MergeProperties { slot, props } => SetItemSpec::Merge {
                slot: *slot,
                props: self.compile_write_props(props)?,
            },
        })
    }

    /// `execute.rs:4153-4190`.
    fn compile_remove<P: ProfileSink + 't>(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundRemoveClause,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let _local_read = self.local_read()?;
        let eager_id = self.fresh_id_for(group);
        let eager: BoxedOp<'t, P> =
            self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)));

        let mut items = Vec::with_capacity(clause.items.len());
        for item in &clause.items {
            items.push(match item {
                BoundRemoveItem::Property { slot, key } => RemoveItemSpec::Property {
                    slot: *slot,
                    key: self.resolve_prop_key(key)?,
                },
                BoundRemoveItem::Label { slot, labels } => {
                    let mut ids = Vec::with_capacity(labels.len());
                    for l in labels {
                        ids.push(self.resolve_label(l)?);
                    }
                    RemoveItemSpec::Label {
                        slot: *slot,
                        labels: ids,
                    }
                }
            });
        }

        let id = self.fresh_id_for(group);
        let remove: BoxedOp<'t, P> =
            self.maybe_timed(id, Box::new(Remove::new(id, eager, items, write)));
        let out_id = self.fresh_id_for(group);
        Ok(self.maybe_timed(out_id, Box::new(Eager::new(out_id, remove))))
    }

    /// `execute.rs:4192-4226`: no `Eager` on either side.
    fn compile_delete<P: ProfileSink + 't>(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundDeleteClause,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let _local_read = self.local_read()?;
        let items: Vec<ProjectFn<'t>> = clause
            .items
            .iter()
            .map(|expr| self.project_fn(expr.clone()))
            .collect();

        let id = self.fresh_id_for(group);
        Ok(self.maybe_timed(
            id,
            Box::new(Delete::new(id, child, clause.detach, items, write)),
        ))
    }
}

// ---- the arms' legs ----------------------------------------------------------------------------

type Owned = OwnedTemporaryDatabase<Database>;

/// `a` with `labels` and `props`, `b`, and `a -[:R]-> b`, committed. Returns `[a, b]` and the edge.
fn seeded(
    tag: &str,
    labels: &[&str],
    props: &[(&str, i64)],
) -> (TemporaryCleanupAuthority, Owned, [NodeId; 2], EdgeId) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let write = owned.handle().begin_write().expect("write");
    let labels = labels.iter().map(|l| write.intern_label(l).expect("label"));
    let props = props.iter().map(|&(k, v)| {
        let key = write.intern_propkey(k).expect("key");
        (key, Value::Int(v))
    });
    let a = write
        .create_node(labels.collect(), props.collect())
        .expect("a");
    let b = write.create_node(Vec::new(), PropMap::new()).expect("b");
    let r = write.intern_reltype("R").expect("type");
    let r = write.create_edge(a, b, r, PropMap::new()).expect("r");
    write.commit().expect("commit");
    (authority, owned, [a, b], r)
}

/// Drives `op` to its end, counting rows.
fn drive<P: ProfileSink>(
    mut op: BoxedOp<'_, P>,
    ctx: &ExecCtx<'_, P>,
) -> Result<usize, TraverseError> {
    let mut frame = Frame::new(4, 0);
    let mut rows = 0;
    while op.next(&mut frame, ctx)? {
        rows += 1;
    }
    Ok(rows)
}

/// The arm's group: each id records the one row and is timed iff the compiler is.
fn assert_group(compiler: &Compiler<'_, LocalRead<'_>>, profile: &CollectProfile, ids: &[u16]) {
    let ids: Vec<OpId> = ids.iter().map(|&i| OpId(i)).collect();
    assert_eq!(compiler.node_groups, std::slice::from_ref(&ids));
    for id in ids {
        assert_eq!(profile.rows_for(id), 1, "{id:?}");
        let untimed = profile.time_coarse_for(id).is_zero();
        assert_eq!(untimed, !compiler.timed, "{id:?}");
    }
}

/// `SET a = {k1: 2}, a.k3 = 4, a += {k2: 3}, a:New:Tag` over `a:Old {k0: 9}`.
#[test]
fn the_set_arm_compiles_every_form() {
    let (_authority, owned, [a, _], _) = seeded("contract-set-arm", &["Old"], &[("k0", 9)]);
    let db = owned.handle();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = db.begin_write().expect("write");
        {
            let local = write.local_read();
            let mut compiler = Compiler::new(Some(&write), Some(&local), db.database_id(), timed);
            let items = vec![
                BoundSetItem::ReplaceProperties {
                    slot: 1,
                    props: vec![("k1", Expr::Int(2))],
                },
                BoundSetItem::Property {
                    slot: 1,
                    key: "k3",
                    value: Expr::Int(4),
                },
                BoundSetItem::MergeProperties {
                    slot: 1,
                    props: vec![("k2", Expr::Int(3))],
                },
                BoundSetItem::Label {
                    slot: 1,
                    labels: vec!["New", "Tag"],
                },
            ];
            let input = Box::new(NodesByIds::new(OpId(0), vec![a], 1));
            let clause = BoundSetClause { items };
            let op = compiler
                .compile_plan(PhysicalPlan::SetProp { input, clause })
                .expect("compiles");
            assert_eq!(drive(op, &ctx).expect("drive"), 1);
            assert_group(&compiler, &profile, &[1, 2, 3]);
            let node = local.node(a, db.database_id()).expect("read").expect("a");
            let label = |l| write.intern_label(l).expect("label");
            assert_eq!(node.labels, [label("Old"), label("New"), label("Tag")]);
            let key = |k| write.intern_propkey(k).expect("key");
            let expected = PropMap::from([
                (key("k1"), Value::Int(2)),
                (key("k2"), Value::Int(3)),
                (key("k3"), Value::Int(4)),
            ]);
            assert_eq!(format!("{:?}", node.props), format!("{expected:?}"));
        }
        write.rollback();
    }
}

/// `REMOVE a.k0, a:L1:L2` over `a:Old:L1:L2 {k0: 9, k1: 8}`.
#[test]
fn the_remove_arm_compiles_both_forms() {
    let labels = ["Old", "L1", "L2"];
    let (_authority, owned, [a, _], _) =
        seeded("contract-remove-arm", &labels, &[("k0", 9), ("k1", 8)]);
    let db = owned.handle();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = db.begin_write().expect("write");
        {
            let local = write.local_read();
            let mut compiler = Compiler::new(Some(&write), Some(&local), db.database_id(), timed);
            let items = vec![
                BoundRemoveItem::Property { slot: 1, key: "k0" },
                BoundRemoveItem::Label {
                    slot: 1,
                    labels: vec!["L1", "L2"],
                },
            ];
            let input = Box::new(NodesByIds::new(OpId(0), vec![a], 1));
            let clause = BoundRemoveClause { items };
            let op = compiler
                .compile_plan(PhysicalPlan::Remove { input, clause })
                .expect("compiles");
            assert_eq!(drive(op, &ctx).expect("drive"), 1);
            assert_group(&compiler, &profile, &[1, 2, 3]);
            let node = local.node(a, db.database_id()).expect("read").expect("a");
            assert_eq!(node.labels, [write.intern_label("Old").expect("Old")]);
            let k1 = write.intern_propkey("k1").expect("k1");
            let expected = PropMap::from([(k1, Value::Int(8))]);
            assert_eq!(format!("{:?}", node.props), format!("{expected:?}"));
        }
        write.rollback();
    }
}

/// `DELETE a` and `DETACH DELETE a` over `a -[r]-> b`.
#[test]
fn the_delete_arm_passes_detach() {
    let (_authority, owned, [a, b], r) = seeded("contract-delete-arm", &[], &[]);
    let db = owned.handle();
    let id = db.database_id();
    for (timed, detach) in [(false, false), (false, true), (true, true)] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = db.begin_write().expect("write");
        {
            let local = write.local_read();
            let mut compiler = Compiler::new(Some(&write), Some(&local), id, timed);
            let input = Box::new(NodesByIds::new(OpId(0), vec![a], 2));
            let clause = BoundDeleteClause {
                detach,
                items: vec![Expr::Slot(2)],
            };
            let op = compiler
                .compile_plan(PhysicalPlan::Delete { input, clause })
                .expect("compiles");
            let result = drive(op, &ctx);
            if detach {
                assert_eq!(result.expect("drive"), 1);
                assert_group(&compiler, &profile, &[1]);
            } else {
                let error = result.expect_err("a has an edge");
                assert!(
                    matches!(error, TraverseError::NodeHasEdges(n) if n == a),
                    "{error:?}"
                );
            }
            assert_eq!(local.node(a, id).expect("read").is_none(), detach);
            assert_eq!(local.edge(r, id).expect("read").is_none(), detach);
            assert!(local.node(b, id).expect("read").is_some());
        }
        write.rollback();
    }
}

/// `execute.rs:3902-3912`: each arm refuses without the write, and without its read view (`REMOVE`
/// and `DELETE` fetch it and discard it).
#[test]
fn a_write_arm_needs_the_write_and_its_read_view() {
    let (_authority, owned, _, _) = seeded("contract-write-arm-refusal", &[], &[]);
    let db = owned.handle();
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let plan = |arm| -> PhysicalPlan<'_, CollectProfile> {
            let input = Box::new(SingleRow::new(OpId(0)));
            match arm {
                0 => PhysicalPlan::SetProp {
                    input,
                    clause: BoundSetClause { items: Vec::new() },
                },
                1 => PhysicalPlan::Remove {
                    input,
                    clause: BoundRemoveClause { items: Vec::new() },
                },
                _ => PhysicalPlan::Delete {
                    input,
                    clause: BoundDeleteClause {
                        detach: false,
                        items: Vec::new(),
                    },
                },
            }
        };
        for arm in 0..3 {
            for (write, local) in [(None, Some(&local)), (Some(&write), None)] {
                let mut compiler = Compiler::new(write, local, db.database_id(), false);
                let Err(ExecError::Unsupported(reason)) = compiler.compile_plan(plan(arm)) else {
                    panic!("arm {arm} compiled without its write or read view")
                };
                assert_eq!(reason, EXECUTE_WRITE);
            }
        }
    }
    write.rollback();
}

/// `execute.rs:3926-3937`: a resolver's storage refusal reaches the caller through
/// `map_write_error`; here interning a new key past a zero mutation budget.
#[test]
fn a_resolver_refusal_arrives_through_map_write_error() {
    let target = TemporaryDatabaseTarget::reserve("contract-write-resolve").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let limits = WriteLimits {
        max_write_mutations: 0,
        ..WriteLimits::default()
    };
    let owned =
        OwnedTemporaryDatabase::create(&authority, |p| Database::create_with_limits(p, limits))
            .expect("db");
    let db = owned.handle();
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let mut compiler = Compiler::new(Some(&write), Some(&local), db.database_id(), false);
        let items = vec![BoundSetItem::Property {
            slot: 0,
            key: "k",
            value: Expr::Int(1),
        }];
        let input: BoxedOp<'_, CollectProfile> = Box::new(SingleRow::new(OpId(0)));
        let clause = BoundSetClause { items };
        let Err(ExecError::Traverse(error)) =
            compiler.compile_plan(PhysicalPlan::SetProp { input, clause })
        else {
            panic!("a new key past the budget is refused")
        };
        assert!(
            matches!(error, TraverseError::WriteTooLarge(_)),
            "{error:?}"
        );
    }
    write.rollback();
}

// ---- the flows, committed or rolled back, then reopened --------------------------------------

fn reopen(authority: &TemporaryCleanupAuthority, owned: Owned) -> Owned {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |p| Database::open(p)).expect("reopen")
}

/// `Person`s named `names` under `limits`, committed; returns them and the `name` key.
fn people(
    tag: &str,
    names: &[&str],
    limits: WriteLimits,
) -> (TemporaryCleanupAuthority, Owned, Vec<NodeId>, PropKeyId) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let create = |p: &_| Database::create_with_limits(p, limits);
    let owned = OwnedTemporaryDatabase::create(&authority, create).expect("db");
    let write = owned.handle().begin_write().expect("write");
    let person = write.intern_label("Person").expect("Person");
    let name = write.intern_propkey("name").expect("name");
    let ids = names
        .iter()
        .map(|&n| {
            let props = PropMap::from([(name, Value::Str(n.into()))]);
            write.create_node(vec![person], props).expect("person")
        })
        .collect();
    write.commit().expect("commit");
    (authority, owned, ids, name)
}

/// `KNOWS` edges for `pairs`, committed.
fn knows(db: &Database, pairs: &[(NodeId, NodeId)]) {
    let write = db.begin_write().expect("write");
    let ty = write.intern_reltype("KNOWS").expect("KNOWS");
    for &(a, b) in pairs {
        write.create_edge(a, b, ty, PropMap::new()).expect("edge");
    }
    write.commit().expect("commit");
}

/// Each node's property values in key order, `None` once deleted.
fn values(db: &Database, ids: &[NodeId]) -> String {
    let node = |&id| db.node(id).expect("read");
    let values = |n: NodeSnapshot| n.props.into_values().collect::<Vec<_>>();
    let all: Vec<_> = ids.iter().map(|id| node(id).map(values)).collect();
    format!("{all:?}")
}

/// Each name as a node's only value: `[Some(["A"]), …]`.
fn named(names: &[&str]) -> String {
    let all: Vec<_> = names
        .iter()
        .map(|&n| Some([Value::Str(n.into())]))
        .collect();
    format!("{all:?}")
}

/// Compiles `plan` over `write` and drives it under `ctx` below `above` (a `LIMIT` or `SKIP`
/// compiled above the write clause), returning the rows out.
fn run<'t, P: ProfileSink + 't>(
    write: &'t WriteTxn<'t>,
    local: &'t LocalRead<'_>,
    db: DatabaseId,
    plan: PhysicalPlan<'t, P>,
    above: fn(BoxedOp<'t, P>) -> BoxedOp<'t, P>,
    ctx: &ExecCtx<'_, P>,
) -> String {
    let mut compiler = Compiler::new(Some(write), Some(local), db, false);
    let op = compiler.compile_plan(plan).expect("compiles");
    format!("{:?}", drive(above(op), ctx))
}

fn id(owned: &Owned) -> DatabaseId {
    owned.handle().database_id()
}

fn plain<'t, P>(op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
    op
}

fn limit_1<'t, P: ProfileSink + 't>(op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
    Box::new(Limit::new(OpId(9), op, 1))
}

fn skip_2<'t, P: ProfileSink + 't>(op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
    Box::new(Skip::new(OpId(9), op, 2))
}

fn ctx(gov: &MemoryGovernor) -> ExecCtx<'_, NoProfile> {
    ExecCtx::new(&NoProfile, gov, Caps::default())
}

/// `MATCH (a:Person)` over `ids`, `a` in slot 0.
fn matched<'t, P: ProfileSink + 't>(ids: &[NodeId]) -> BoxedOp<'t, P> {
    Box::new(NodesByIds::new(OpId(0), ids.to_vec(), 0))
}

fn delete<'t, P>(input: BoxedOp<'t, P>, detach: bool, items: Vec<Expr>) -> PhysicalPlan<'t, P> {
    let clause = BoundDeleteClause { detach, items };
    PhysicalPlan::Delete { input, clause }
}

/// Adapted from `phase4_write_set.rs:385-406`, whose `SET a.name = a.name + '_tag'` needs `+`,
/// which the cut `Expr` lacks: `MATCH (a:Person) SET a.copy = a.name` sets each row's own name on
/// a separate key, so no same-key read-modify-write is exercised.
#[test]
fn set_uses_each_rows_own_value() {
    let names = ["A", "B", "C"];
    let (authority, owned, ids, name) = people("flow-set-own", &names, WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    {
        let local = write.local_read();
        let items = vec![BoundSetItem::Property {
            slot: 1,
            key: "copy",
            value: Expr::Prop(1, name),
        }];
        let clause = BoundSetClause { items };
        let input = Box::new(NodesByIds::new(OpId(0), ids.clone(), 1));
        let plan = PhysicalPlan::SetProp { input, clause };
        assert_eq!(
            run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
            "Ok(3)"
        );
    }
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    let copied: Vec<_> = names.iter().map(|&n| Some(strs(&[n, n]))).collect();
    assert_eq!(values(owned.handle(), &ids), format!("{copied:?}"));
}

fn strs(values: &[&str]) -> Vec<Value> {
    values.iter().map(|&v| Value::Str(v.into())).collect()
}

/// `phase4_write_set.rs:408-484`: `SET a.age = 1 RETURN a SKIP 2`, then `REMOVE a.age RETURN a
/// SKIP 2`, then both again with `LIMIT 1`: each returns one row and writes every matched row.
#[test]
fn limit_and_skip_above_set_and_remove_write_every_row() {
    let names = ["A", "B", "C"];
    let (authority, mut owned, ids, _) = people("flow-limit", &names, WriteLimits::default());
    let aged: Vec<_> = names
        .iter()
        .map(|&n| Some([Value::Str(n.into()), Value::Int(1)]))
        .collect();
    let aged = format!("{aged:?}");
    for (set, limit) in [(true, false), (false, false), (true, true), (false, true)] {
        let above = if limit { limit_1 } else { skip_2 };
        let gov = MemoryGovernor::new(1 << 20);
        let write = owned.handle().begin_write().expect("write");
        {
            let local = write.local_read();
            let input = matched(&ids);
            let plan = if set {
                let items = vec![BoundSetItem::Property {
                    slot: 0,
                    key: "age",
                    value: Expr::Int(1),
                }];
                let clause = BoundSetClause { items };
                PhysicalPlan::SetProp { input, clause }
            } else {
                let items = vec![BoundRemoveItem::Property {
                    slot: 0,
                    key: "age",
                }];
                let clause = BoundRemoveClause { items };
                PhysicalPlan::Remove { input, clause }
            };
            assert_eq!(
                run(&write, &local, id(&owned), plan, above, &ctx(&gov)),
                "Ok(1)"
            );
        }
        write.commit().expect("commit");
        owned = reopen(&authority, owned);
        let expected = if set { aged.clone() } else { named(&names) };
        assert_eq!(values(owned.handle(), &ids), expected);
    }
}

/// `UNWIND $rows AS r CREATE (n:Person {k: r, …})` with one entry per key, `r` in slot 0 and `n` in
/// slot 1.
fn created<'t, P: ProfileSink + 't>(
    write: &'t WriteTxn<'t>,
    params: &'t HashMap<String, Value>,
    keys: &[PropKeyId],
) -> BoxedOp<'t, P> {
    let source = UnwindSource::Parameter("rows".into());
    let unwind = Box::new(ApplyUnwind::new(OpId(0), None, source, params, 0));
    let r = || -> ProjectFn<'t> { Box::new(|frame| Ok(frame.get(0).clone())) };
    let node = CreateNodeSpec {
        slot: 1,
        labels: vec![write.intern_label("Person").expect("Person")],
        props: keys.iter().map(|&k| (k, r())).collect(),
    };
    Box::new(Create::new(OpId(1), unwind, vec![node], Vec::new(), write))
}

fn rows(values: Vec<Value>) -> HashMap<String, Value> {
    HashMap::from([("rows".to_string(), Value::List(values))])
}

/// `mutation_consumers.rs:117-189`: `UNWIND $rows AS r CREATE (n:Person) SET n.key = r` keys each
/// node with its own row; `… CREATE (n:Person {key: r, copy: r}) REMOVE n.key` leaves both nodes
/// unkeyed (`copy` shows each was created keyed).
#[test]
fn create_then_set_or_remove_writes_each_generated_row() {
    let (authority, mut owned, _, _) = people("flow-create-set", &[], WriteLimits::default());
    let params = rows(strs(&["p", "q"]));
    for set in [true, false] {
        let gov = MemoryGovernor::new(1 << 20);
        let write = owned.handle().begin_write().expect("write");
        {
            let local = write.local_read();
            let keys = ["key", "copy"].map(|k| write.intern_propkey(k).expect("key"));
            let plan = if set {
                let items = vec![BoundSetItem::Property {
                    slot: 1,
                    key: "key",
                    value: Expr::Slot(0),
                }];
                let clause = BoundSetClause { items };
                let input = created(&write, &params, &[]);
                PhysicalPlan::SetProp { input, clause }
            } else {
                let items = vec![BoundRemoveItem::Property {
                    slot: 1,
                    key: "key",
                }];
                let clause = BoundRemoveClause { items };
                let input = created(&write, &params, &keys);
                PhysicalPlan::Remove { input, clause }
            };
            assert_eq!(
                run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
                "Ok(2)"
            );
        }
        write.commit().expect("commit");
        owned = reopen(&authority, owned);
    }
    let all: Vec<NodeId> = (0..4).map(NodeId).collect();
    let keys = [strs(&["p"]), strs(&["q"]), strs(&["p"]), strs(&["q"])].map(Some);
    assert_eq!(values(owned.handle(), &all), format!("{keys:?}"));
}

/// The targets a carried value meets.
enum Target {
    Set(BoundSetItem),
    Remove(BoundRemoveItem),
    Delete,
}

/// `mutation_consumers.rs:191-509`, `phase4_write_set.rs:493-525`: with `r` a carried value,
/// `DELETE r` is `NotAnEntity`; a property, replace or non-empty merge target `SlotNotEntity`; a
/// label target `SlotNotNode`; an empty merge a no-op. Nothing changes.
#[test]
fn a_carried_value_keeps_each_targets_type_error() {
    let (authority, owned, ids, _) = people("flow-carried", &["keep"], WriteLimits::default());
    let params = rows(strs(&["x"]));
    let key = || vec![("key", Expr::Int(1))];
    let label = || vec!["Person"];
    let cases = [
        (Target::Delete, r#"Err(NotAnEntity("a value"))"#),
        (
            Target::Remove(BoundRemoveItem::Property {
                slot: 0,
                key: "key",
            }),
            "Err(SlotNotEntity(0))",
        ),
        (
            Target::Remove(BoundRemoveItem::Label {
                slot: 0,
                labels: label(),
            }),
            "Err(SlotNotNode(0))",
        ),
        (
            Target::Set(BoundSetItem::Property {
                slot: 0,
                key: "key",
                value: Expr::Int(1),
            }),
            "Err(SlotNotEntity(0))",
        ),
        (
            Target::Set(BoundSetItem::Label {
                slot: 0,
                labels: label(),
            }),
            "Err(SlotNotNode(0))",
        ),
        (
            Target::Set(BoundSetItem::ReplaceProperties {
                slot: 0,
                props: key(),
            }),
            "Err(SlotNotEntity(0))",
        ),
        (
            Target::Set(BoundSetItem::MergeProperties {
                slot: 0,
                props: key(),
            }),
            "Err(SlotNotEntity(0))",
        ),
        (
            Target::Set(BoundSetItem::MergeProperties {
                slot: 0,
                props: Vec::new(),
            }),
            "Ok(1)",
        ),
    ];
    for (target, expected) in cases {
        let gov = MemoryGovernor::new(1 << 20);
        let write = owned.handle().begin_write().expect("write");
        {
            let local = write.local_read();
            let source = UnwindSource::Parameter("rows".into());
            let input = Box::new(ApplyUnwind::new(OpId(0), None, source, &params, 0));
            let plan = match target {
                Target::Set(item) => PhysicalPlan::SetProp {
                    input,
                    clause: BoundSetClause { items: vec![item] },
                },
                Target::Remove(item) => PhysicalPlan::Remove {
                    input,
                    clause: BoundRemoveClause { items: vec![item] },
                },
                Target::Delete => delete(input, false, vec![Expr::Slot(0)]),
            };
            assert_eq!(
                run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
                expected
            );
        }
        write.commit().expect("commit");
    }
    let owned = reopen(&authority, owned);
    assert_eq!(owned.handle().node_count().expect("count"), 1);
    assert_eq!(values(owned.handle(), &ids), named(&["keep"]));
}

/// `phase4_write_delete.rs:281-301`: `MATCH (a:Person) DELETE a RETURN 1 LIMIT 1` deletes all.
#[test]
fn delete_under_limit_deletes_every_row() {
    let (authority, owned, ids, _) = people(
        "flow-delete-limit",
        &["A", "B", "C"],
        WriteLimits::default(),
    );
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    {
        let local = write.local_read();
        let plan = delete(matched(&ids), false, vec![Expr::Slot(0)]);
        assert_eq!(
            run(&write, &local, id(&owned), plan, limit_1, &ctx(&gov)),
            "Ok(1)"
        );
    }
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    assert_eq!(values(owned.handle(), &ids), "[None, None, None]");
}

/// `MATCH (a)-[r:KNOWS]-(b)` from `from`, slots `a` 0, `b` 1, `r` 2, over `topology`.
fn expanded<'t>(
    from: &[NodeId],
    topology: &'t StoreProductTopology<LocalRead<'_>>,
    direction: Direction,
) -> BoxedOp<'t, NoProfile> {
    Box::new(Expand::new(
        OpId(0),
        matched(from),
        topology,
        0,
        1,
        2,
        direction,
        None,
    ))
}

/// `phase4_write_delete.rs:201-258`: `MATCH (b)-[r]->(c) DELETE b, r, c` and, over two rows of one
/// node, `MATCH (a {name: 'A'})-[r]->(_) DELETE r, a`: every edge goes before any node.
#[test]
fn delete_takes_every_edge_before_any_node() {
    let names = ["A", "X", "Y", "B", "C"];
    let (authority, owned, ids, _) = people("flow-delete-order", &names, WriteLimits::default());
    let &[a, x, y, b, c] = &ids[..] else {
        panic!("five people")
    };
    knows(owned.handle(), &[(a, x), (a, y), (b, c)]);
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    let topology = StoreProductTopology::new(write.local_read());
    let local = write.local_read();
    let slots = |s: &[usize]| s.iter().map(|&s| Expr::Slot(s)).collect();
    for (from, items, out) in [
        (b, slots(&[0, 2, 1]), "Ok(1)"),
        (a, slots(&[2, 0]), "Ok(2)"),
    ] {
        let input = expanded(&[from], &topology, Direction::Outgoing);
        let plan = delete(input, false, items);
        assert_eq!(
            run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
            out
        );
    }
    drop((local, topology));
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    let expected = format!(
        "{:?}",
        [None, Some(strs(&["X"])), Some(strs(&["Y"])), None, None]
    );
    assert_eq!(values(owned.handle(), &ids), expected);
    assert_eq!(owned.handle().edge_count().expect("count"), 0);
}

/// `phase4_write_delete.rs:260-275`: `MATCH (a)-[r:KNOWS]-(b) DELETE r` binds `r` on two rows and
/// deletes it once.
#[test]
fn an_undirected_match_deletes_its_edge_once() {
    let (authority, owned, ids, _) =
        people("flow-delete-twice", &["A", "B"], WriteLimits::default());
    knows(owned.handle(), &[(ids[0], ids[1])]);
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    let topology = StoreProductTopology::new(write.local_read());
    let local = write.local_read();
    let input = expanded(&ids, &topology, Direction::Both);
    let plan = delete(input, false, vec![Expr::Slot(2)]);
    assert_eq!(
        run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
        "Ok(2)"
    );
    drop((local, topology));
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    assert_eq!(owned.handle().edge_count().expect("count"), 0);
    assert_eq!(values(owned.handle(), &ids), named(&["A", "B"]));
}

/// `phase4_write_delete.rs:327-363`: `MATCH (a:Person) DELETE a` over `Solo`, then `Linked` (with
/// an edge) is `NodeHasEdges` after `Solo` is deleted; the rollback restores both.
#[test]
fn a_refused_delete_rolls_back_the_whole_statement() {
    let names = ["Solo", "Linked", "B"];
    let (authority, owned, ids, _) = people("flow-delete-atomic", &names, WriteLimits::default());
    knows(owned.handle(), &[(ids[1], ids[2])]);
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    {
        let local = write.local_read();
        let plan = delete(matched(&ids), false, vec![Expr::Slot(0)]);
        let refused = format!("Err(NodeHasEdges({:?}))", ids[1]);
        assert_eq!(
            run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
            refused
        );
        let db = owned.handle().database_id();
        assert!(
            local.node(ids[0], db).expect("read").is_none(),
            "Solo went first"
        );
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_eq!(values(owned.handle(), &ids), named(&names));
}

/// `resource_boundaries.rs:628-673`: `MATCH (t) DELETE t` one past `max_rows` refuses before any
/// deletion and exactly at it deletes every row; `:487-556`: under `UNWIND … CREATE … DELETE` the
/// generator refuses first, after its third row.
#[test]
fn delete_refuses_past_max_rows_and_the_generator_refuses_first() {
    let names = ["A", "B", "C", "D"];
    let (authority, owned, ids, _) = people("flow-delete-cap", &names, WriteLimits::default());
    let db = owned.handle().database_id();
    for (max_rows, out, deleted) in [(3, r#"Err(Cap("max_rows"))"#, 0), (4, "Ok(4)", 4)] {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(
            &NoProfile,
            &gov,
            Caps {
                max_rows,
                ..Caps::default()
            },
        );
        let write = owned.handle().begin_write().expect("write");
        {
            let local = write.local_read();
            let plan = delete(matched(&ids), false, vec![Expr::Slot(0)]);
            assert_eq!(run(&write, &local, id(&owned), plan, plain, &ctx), out);
            let gone = ids
                .iter()
                .filter(|&&id| local.node(id, db).expect("read").is_none());
            assert_eq!(gone.count(), deleted);
        }
        write.commit().expect("commit");
    }
    let params = rows((0..4).map(Value::Int).collect());
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(
        &profile,
        &gov,
        Caps {
            max_rows: 3,
            ..Caps::default()
        },
    );
    let write = owned.handle().begin_write().expect("write");
    {
        let local = write.local_read();
        let plan = delete(created(&write, &params, &[]), false, vec![Expr::Slot(1)]);
        assert_eq!(
            run(&write, &local, id(&owned), plan, plain, &ctx),
            r#"Err(Cap("max_rows"))"#
        );
        assert_eq!(profile.rows_for(OpId(0)), 3, "the generator's refusal");
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_eq!(owned.handle().node_count().expect("count"), 0);
}

/// `phase4_write_delete.rs:412-455`: `DETACH DELETE` of a node with 3 relationships over
/// `max_detach_relationships: 2` is `WriteTooLarge` before any detach.
#[test]
fn detach_past_max_detach_relationships_is_write_too_large() {
    let limits = WriteLimits {
        max_detach_relationships: 2,
        ..WriteLimits::default()
    };
    let names = ["Hub", "B1", "B2", "B3"];
    let (authority, owned, ids, _) = people("flow-detach-cap", &names, limits);
    knows(
        owned.handle(),
        &[(ids[0], ids[1]), (ids[0], ids[2]), (ids[0], ids[3])],
    );
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    {
        let local = write.local_read();
        let plan = delete(matched(&ids[..1]), true, vec![Expr::Slot(0)]);
        let out = run(&write, &local, id(&owned), plan, plain, &ctx(&gov));
        assert!(out.starts_with("Err(WriteTooLarge("), "{out}");
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_eq!(values(owned.handle(), &ids), named(&names));
    assert_eq!(owned.handle().edge_count().expect("count"), 3);
}

/// `embedded_gate.rs:2729-2860`: a `SET` under an expired deadline, a `DELETE` under a fired token
/// and a `DETACH DELETE` under an expired deadline each stop with the control's error and roll
/// back, `Ada`'s relationship kept; with no control, the same `SET`, then the same `DETACH DELETE`
/// of `Ada`, commit.
#[test]
fn controlled_writes_roll_back_and_uncontrolled_ones_commit() {
    let names = ["Ada", "B", "C"];
    let (authority, mut owned, ids, _) = people("flow-controlled", &names, WriteLimits::default());
    knows(owned.handle(), &[(ids[0], ids[1])]);
    let fired = CancellationToken::new();
    fired.cancel();
    let expired = Deadline::after(Duration::ZERO);
    let unchanged = named(&names);
    let aged = Some(vec![Value::Str("Ada".into()), Value::Int(999)]);
    let aged = format!("{:?}", [aged, Some(strs(&["B"])), Some(strs(&["C"]))]);
    let gone = format!("{:?}", [None, Some(strs(&["B"])), Some(strs(&["C"]))]);
    let cases = [
        (0, "set", "Err(DeadlineExceeded)", &unchanged, 1),
        (1, "delete", "Err(Cancelled)", &unchanged, 1),
        (0, "detach", "Err(DeadlineExceeded)", &unchanged, 1),
        (2, "set", "Ok(1)", &aged, 1),
        (2, "detach", "Ok(1)", &gone, 0),
    ];
    for (control, kind, out, state, edges) in cases {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = match control {
            0 => ctx(&gov).with_deadline(expired),
            1 => ctx(&gov).with_cancel(fired.clone()),
            _ => ctx(&gov),
        };
        let write = owned.handle().begin_write().expect("write");
        {
            let local = write.local_read();
            let plan = if kind == "set" {
                let items = vec![BoundSetItem::Property {
                    slot: 0,
                    key: "age",
                    value: Expr::Int(999),
                }];
                let clause = BoundSetClause { items };
                PhysicalPlan::SetProp {
                    input: matched(&ids[..1]),
                    clause,
                }
            } else {
                delete(matched(&ids[..1]), kind == "detach", vec![Expr::Slot(0)])
            };
            assert_eq!(
                run(&write, &local, id(&owned), plan, plain, &ctx),
                out,
                "{kind}"
            );
        }
        if control == 2 {
            write.commit().expect("commit");
        } else {
            write.rollback();
        }
        owned = reopen(&authority, owned);
        assert_eq!(&values(owned.handle(), &ids), state, "{kind}");
        assert_eq!(owned.handle().edge_count().expect("count"), edges, "{kind}");
    }
}

/// `phase4_write_set.rs:157-169`, `:274-296`: `MATCH (a)-[r:KNOWS]->(b) SET r.since = 2020`, then
/// `REMOVE r.since`, each committed and reopened; the node keeps its own property.
#[test]
fn set_and_remove_reach_a_relationship_property() {
    let (authority, mut owned, ids, _) =
        people("flow-edge-prop", &["A", "B"], WriteLimits::default());
    let write = owned.handle().begin_write().expect("write");
    let ty = write.intern_reltype("KNOWS").expect("KNOWS");
    let r = write
        .create_edge(ids[0], ids[1], ty, PropMap::new())
        .expect("edge");
    write.commit().expect("commit");
    for set in [true, false] {
        let gov = MemoryGovernor::new(1 << 20);
        let write = owned.handle().begin_write().expect("write");
        let since = write.intern_propkey("since").expect("since");
        let topology = StoreProductTopology::new(write.local_read());
        let local = write.local_read();
        let input = expanded(&ids[..1], &topology, Direction::Outgoing);
        let plan = if set {
            let items = vec![BoundSetItem::Property {
                slot: 2,
                key: "since",
                value: Expr::Int(2020),
            }];
            let clause = BoundSetClause { items };
            PhysicalPlan::SetProp { input, clause }
        } else {
            let items = vec![BoundRemoveItem::Property {
                slot: 2,
                key: "since",
            }];
            let clause = BoundRemoveClause { items };
            PhysicalPlan::Remove { input, clause }
        };
        assert_eq!(
            run(&write, &local, id(&owned), plan, plain, &ctx(&gov)),
            "Ok(1)"
        );
        drop((local, topology));
        write.commit().expect("commit");
        owned = reopen(&authority, owned);
        let props = owned.handle().edge(r).expect("read").expect("edge").props;
        let expected = if set {
            vec![(since, Value::Int(2020))]
        } else {
            vec![]
        };
        assert_eq!(
            format!("{:?}", props.into_iter().collect::<Vec<_>>()),
            format!("{expected:?}")
        );
        assert_eq!(values(owned.handle(), &ids), named(&["A", "B"]));
    }
}

/// `phase4_write_set.rs:171-183`: `MATCH (a:Person) SET a.age = 30 RETURN a.age` returns the
/// value it wrote, read through the write's own read view before commit.
#[test]
fn set_then_return_reads_its_own_write() {
    let (_authority, owned, ids, _) = people("flow-set-return", &["A"], WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 20);
    let write = owned.handle().begin_write().expect("write");
    let age = write.intern_propkey("age").expect("age");
    {
        let local = write.local_read();
        let items = vec![BoundSetItem::Property {
            slot: 0,
            key: "age",
            value: Expr::Int(30),
        }];
        let clause = BoundSetClause { items };
        let plan = PhysicalPlan::SetProp {
            input: matched(&ids),
            clause,
        };
        let mut compiler = Compiler::new(Some(&write), Some(&local), id(&owned), false);
        let mut op = compiler.compile_plan(plan).expect("compiles");
        let ret = compiler.project_fn(Expr::Prop(0, age));
        let ctx = ctx(&gov);
        let mut frame = Frame::new(4, 0);
        let mut returned = Vec::new();
        while op.next(&mut frame, &ctx).expect("row") {
            returned.push(format!("{:?}", ret(&frame).expect("a.age")));
        }
        assert_eq!(returned, [format!("{:?}", EvalCell::Value(Value::Int(30)))]);
        drop((op, ret, compiler));
    }
    write.rollback();
}
