//! The write surface (inventory §1f): `SET` (the `SetProp` and `SetItemSpec` rows) and `REMOVE`
//! (the `Remove` and `RemoveItemSpec` rows).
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
//! A missing member, bound, lifetime or signature is a compile error here; behaviour is proven by
//! the operators' own tests (`tests/setprop_local.rs`, `src/remove.rs`).

use grax_core::{DatabaseId, LabelId, MemoryGovernor, PropKeyId, PropMap, Value};
use grax_storage::{Database, LocalTraversalReadProduct, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    Caps, CollectProfile, Eager, EvalCell, ExecCtx, Frame, NodesByIds, OpId, Operator, ProfileSink,
    ProjectFn, Remove, RemoveItemSpec, SetItemSpec, SetProp,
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
