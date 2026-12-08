//! The `UNWIND` surface (inventory §1e, the `ApplyUnwind` and `UnwindSource` rows).
//!
//! `execute.rs:43` imports `ApplyUnwind` and `:48` `UnwindSource`. `lower_unwind_source`
//! (`execute.rs:3597-3615`) builds `UnwindSource::Parameter(name.clone())` and
//! `UnwindSource::Property { slot: slot.0, key: key.clone() }`; the `PhysicalOp::ApplyUnwind` arm
//! (`execute.rs:2928-2945`) boxes `ApplyUnwind::new(id, child, source, self.params, slot.0)` with
//! `child` `None` for a leading generator and `Some(..)` post-`WITH`.
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! operator's own tests.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, Value};
use grax_traverse::{
    ApplyUnwind, Caps, CollectProfile, EvalCell, ExecCtx, Frame, OpId, Operator, SingleRow,
    UnwindSource,
};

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
