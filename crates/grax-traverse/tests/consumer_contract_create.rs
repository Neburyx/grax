//! The `CREATE` surface (inventory §1f, the `Create`, `CreateNodeSpec` and `CreateEdgeSpec` rows).
//!
//! `execute.rs:43` imports the three names. `compile_create` (`execute.rs:4012-4061`) types the
//! spec lists `Vec<CreateNodeSpec<'t>>` and `Vec<CreateEdgeSpec<'t>>` (`:4024-4025`), builds both
//! as struct literals with every field named (`:4045-4051`, `:4079-4083`), and boxes
//! `Create::new(id, eager, nodes, edges, write)` over an input-side `Eager`, inside an output-side
//! `Eager` (`:4016-4021`, `:4057-4060`), with `write: &'t WriteTxn<'t>` (`:3902`).
//!
//! A missing member, bound, lifetime or signature is a compile error here; behaviour is proven by
//! the operator's own tests.

use grax_core::{LabelId, MemoryGovernor, PropKeyId, RelTypeId, Value};
use grax_storage::{Database, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    Caps, CollectProfile, Create, CreateEdgeSpec, CreateNodeSpec, Eager, EvalCell, ExecCtx, Frame,
    OpId, Operator, ProfileSink, ProjectFn, SingleRow,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

fn int<'t>(i: i64) -> ProjectFn<'t> {
    Box::new(move |_| Ok(EvalCell::Value(Value::Int(i))))
}

/// `compile_create` for `CREATE (a:L {v: 1})-[r:R {w: 2}]->(b:L)`: slots `a` 0, `b` 1, `r` 2.
fn compile_create<'t, P: ProfileSink + 't>(
    child: BoxedOp<'t, P>,
    write: &'t WriteTxn<'t>,
) -> BoxedOp<'t, P> {
    let eager: BoxedOp<'t, P> = Box::new(Eager::new(OpId(1), child));
    let mut nodes: Vec<CreateNodeSpec<'t>> = Vec::new();
    let mut edges: Vec<CreateEdgeSpec<'t>> = Vec::new();
    for (slot, props) in [(0, vec![(PropKeyId(0), int(1))]), (1, Vec::new())] {
        nodes.push(CreateNodeSpec {
            slot,
            labels: vec![LabelId(0)],
            props,
        });
    }
    edges.push(CreateEdgeSpec {
        from_slot: 0,
        to_slot: 1,
        edge_slot: Some(2),
        rel_type: RelTypeId(0),
        props: vec![(PropKeyId(1), int(2))],
    });
    let create: BoxedOp<'t, P> = Box::new(Create::new(OpId(2), eager, nodes, edges, write));
    Box::new(Eager::new(OpId(3), create))
}

#[test]
fn create_value_position() {
    let target = TemporaryDatabaseTarget::reserve("contract-create").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let write = owned.handle().begin_write().expect("write");
    let mut op = compile_create(Box::new(SingleRow::new(OpId(0))), &write);
    let mut frame = Frame::new(3, 0);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    let a = frame.node_at(0).expect("a");
    assert!(frame.node_at(1).is_ok());
    assert!(frame.get(2).as_edge().is_some());
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    drop(op);
    assert_eq!(profile.rows_for(OpId(2)), 1);
    assert!(
        owned.handle().node(a).expect("read").is_none(),
        "not committed"
    );
    write.rollback();
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).expect("reopen");
    assert!(
        owned.handle().node(a).expect("read").is_none(),
        "rolled back"
    );
}
