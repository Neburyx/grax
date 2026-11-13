//! `proptest` generators for the oracle alphabet and `Value`.

use crate::oracle::{EntityRef, Op};
use grax_core::Value;
use proptest::prelude::*;

/// A bounded, recursive `Value` strategy (scalars + small nested list/map).
pub fn arb_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::Int),
        any::<f64>().prop_map(Value::Float),
        "[a-z]{0,6}".prop_map(Value::Str),
        prop::collection::vec(any::<u8>(), 0..6).prop_map(Value::Bytes),
    ];
    leaf.prop_recursive(3, 12, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::List),
            prop::collection::btree_map("[a-z]{1,3}", inner, 0..4).prop_map(Value::Map),
        ]
    })
}

/// A small op strategy over a fixed id space (for oracle-parity property tests).
pub fn arb_op() -> impl Strategy<Value = Op> {
    let id = 0u64..8;
    prop_oneof![
        (id.clone(), prop::collection::vec(0u32..4, 0..3))
            .prop_map(|(id, labels)| Op::AddNode { id, labels }),
        (id.clone(), id.clone(), id.clone(), 0u32..3).prop_map(|(edge, src, dst, ty)| {
            Op::AddEdge {
                id: edge,
                src,
                dst,
                ty,
            }
        }),
        (id.clone(), 0u32..4, arb_value()).prop_map(|(n, key, value)| Op::SetProp {
            entity: EntityRef::Node(n),
            key,
            value
        }),
        (id.clone(), 0u32..4).prop_map(|(n, key)| Op::RemoveProp {
            entity: EntityRef::Node(n),
            key
        }),
        id.clone().prop_map(|id| Op::DeleteNode { id }),
    ]
}
