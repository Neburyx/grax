//! The write surface (inventory §1f): `SET` (the `SetProp` and `SetItemSpec` rows), `REMOVE` (the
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
//! The rest mirrors the compile path at the consumer's own text: the `PhysicalPlan::SetProp` and
//! `Remove` arms (`execute.rs:2845-2854`), `compile_set` (`:4093-4119`), `compile_set_item`
//! (`:4121-4151`) and `compile_remove` (`:4153-4190`), over stand-ins for the bound clauses and the
//! compiler (`maybe_timed`, `:2771-2777`; `write_txn`/`local_read`, `:3902-3912`; the resolvers,
//! `:3926-3987`). Its legs drive every `SET` and `REMOVE` form, timed and untimed, over a real
//! write transaction, and the refusals when the write or its read view is missing. Not mirrored:
//! the resolvers' `Known` arms, and the evaluator behind `project_fn` (V1's), cut to a literal.

use grax_core::{
    DatabaseId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, LocalRead, LocalTraversalReadProduct, WriteLimits, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    map_write_error, Caps, CollectProfile, Delete, Eager, EvalCell, ExecCtx, Frame, NodesByIds,
    OpId, Operator, ProfileSink, ProjectFn, Remove, RemoveItemSpec, SetItemSpec, SetProp,
    SingleRow, Timed, TraverseError,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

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
    let expected = PropMap::from([(PropKeyId(1), Value::Int(2)), (PropKeyId(2), Value::Int(3))]);
    assert_eq!(format!("{:?}", pending.props), format!("{expected:?}"));
    drop(local);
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
    let local = write.local_read();
    let pending = local.node(a, db.database_id()).expect("read").expect("a");
    assert_eq!(pending.labels, [LabelId(0)]);
    let expected = PropMap::from([(PropKeyId(1), Value::Int(8))]);
    assert_eq!(format!("{:?}", pending.props), format!("{expected:?}"));
    drop(local);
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
    let local = write.local_read();
    let id = db.database_id();
    assert!(local.node(a, id).expect("read").is_none(), "a detached");
    assert!(local.edge(r, id).expect("read").is_none(), "with its edge");
    assert!(local.node(b, id).expect("read").is_some());
    drop(local);
    write.rollback();
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    let after = owned.handle();
    assert!(after.node(a).expect("read").is_some(), "rolled back");
    assert!(after.edge(r).expect("read").is_some(), "rolled back");
}

// ---- the write arms (`execute.rs:2845-2854`, `:4087-4190`) ------------------------------------

/// `ast::Expr`, cut to what the legs write: a literal.
#[derive(Clone)]
enum Expr {
    Int(i64),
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

/// The write arms' plans, each input compiled already.
enum PhysicalPlan<'t, P> {
    SetProp {
        input: BoxedOp<'t, P>,
        clause: BoundSetClause,
    },
    Remove {
        input: BoxedOp<'t, P>,
        clause: BoundRemoveClause,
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

/// The compiler state the write steps read (`execute.rs:720-760`): the write transaction, its read
/// view, the database, the id counter with its node groups, and the timing flag.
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

    /// `execute.rs:3731-3746`, over the cut `Expr`.
    fn project_fn(&self, expr: Expr) -> ProjectFn<'t> {
        Box::new(move |_: &Frame| match &expr {
            Expr::Int(i) => Ok(EvalCell::Value(Value::Int(*i))),
        })
    }

    /// The `PhysicalPlan::SetProp` and `Remove` arms (`execute.rs:2845-2854`); each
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
}

// ---- the arms' legs ----------------------------------------------------------------------------

type Owned = OwnedTemporaryDatabase<Database>;

/// `a` with `labels` and `props`, committed.
fn seeded(
    tag: &str,
    labels: &[&str],
    props: &[(&str, i64)],
) -> (TemporaryCleanupAuthority, Owned, NodeId) {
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
    write.commit().expect("commit");
    (authority, owned, a)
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
    let (_authority, owned, a) = seeded("contract-set-arm", &["Old"], &[("k0", 9)]);
    let db = owned.handle();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = db.begin_write().expect("write");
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
        drop(local);
        write.rollback();
    }
}

/// `REMOVE a.k0, a:L1:L2` over `a:Old:L1:L2 {k0: 9, k1: 8}`.
#[test]
fn the_remove_arm_compiles_both_forms() {
    let labels = ["Old", "L1", "L2"];
    let (_authority, owned, a) = seeded("contract-remove-arm", &labels, &[("k0", 9), ("k1", 8)]);
    let db = owned.handle();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let write = db.begin_write().expect("write");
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
        drop(local);
        write.rollback();
    }
}

/// `execute.rs:3902-3912`: each arm refuses without the write, and without its read view (`REMOVE`
/// fetches it and discards it).
#[test]
fn a_write_arm_needs_the_write_and_its_read_view() {
    let (_authority, owned, _) = seeded("contract-write-arm-refusal", &[], &[]);
    let db = owned.handle();
    let write = db.begin_write().expect("write");
    let local = write.local_read();
    let plan = |arm| -> PhysicalPlan<'_, CollectProfile> {
        let input = Box::new(SingleRow::new(OpId(0)));
        match arm {
            0 => PhysicalPlan::SetProp {
                input,
                clause: BoundSetClause { items: Vec::new() },
            },
            _ => PhysicalPlan::Remove {
                input,
                clause: BoundRemoveClause { items: Vec::new() },
            },
        }
    };
    for arm in 0..2 {
        for (write, local) in [(None, Some(&local)), (Some(&write), None)] {
            let mut compiler = Compiler::new(write, local, db.database_id(), false);
            let Err(ExecError::Unsupported(reason)) = compiler.compile_plan(plan(arm)) else {
                panic!("arm {arm} compiled without its write or read view")
            };
            assert_eq!(reason, EXECUTE_WRITE);
        }
    }
    drop(local);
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
    drop(local);
    write.rollback();
}
