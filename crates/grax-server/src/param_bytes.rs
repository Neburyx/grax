//! What a request's parameters hold in memory, as charged to the memory ceiling while a statement
//! waits and runs.

use std::collections::HashMap;
use std::mem::size_of;

use grax_core::Value;

/// Keys a B-tree node has room for, in the standard library's `BTreeMap`.
const NODE_KEYS: usize = 11;
/// A map's leaf node: a parent pointer, two 16-bit counters with their padding, and the key and
/// value arrays, allocated whole however few are in use.
const LEAF_BYTES: usize = 2 * size_of::<usize>() + NODE_KEYS * size_of::<(String, Value)>();
/// An inner node is a leaf with a pointer to each child.
const INNER_BYTES: usize = LEAF_BYTES + (NODE_KEYS + 1) * size_of::<usize>();

/// The bytes `params` holds on the heap: the table, then every name's, string's and list's
/// capacity and every map's nodes. The allocator's own rounding is not counted.
pub(crate) fn param_bytes(params: &HashMap<String, Value>) -> usize {
    params
        .iter()
        .fold(table_bytes(params.capacity()), |total, (name, value)| {
            total
                .saturating_add(name.capacity())
                .saturating_add(value_bytes(value))
        })
}

/// A hash table for `capacity` entries: at most 7/8 of its buckets (all but one of a small
/// table's), each an entry and a control byte, and one spare group of 16 control bytes.
fn table_bytes(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let buckets = if capacity < 8 {
        capacity + 1
    } else {
        capacity / 7 * 8
    };
    buckets
        .saturating_mul(size_of::<(String, Value)>() + 1)
        .saturating_add(16)
}

/// The heap bytes behind one value, not the slot that holds it.
fn value_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_) => 0,
        Value::Str(s) => s.capacity(),
        Value::Bytes(b) => b.capacity(),
        Value::List(items) => items.iter().fold(
            items.capacity().saturating_mul(size_of::<Value>()),
            |total, item| total.saturating_add(value_bytes(item)),
        ),
        Value::Map(map) => map
            .iter()
            .fold(node_bytes(map.len()), |total, (key, value)| {
                total
                    .saturating_add(key.capacity())
                    .saturating_add(value_bytes(value))
            }),
    }
}

/// The nodes of a map of `entries`, built from a whole iterator as parameters are: nodes are
/// filled to the last key, and each node but the last is followed by one key in the level above.
fn node_bytes(entries: usize) -> usize {
    if entries == 0 {
        return 0;
    }
    let mut level = entries / (NODE_KEYS + 1) + 1;
    let mut total = level.saturating_mul(LEAF_BYTES);
    while level > 1 {
        level = level.div_ceil(NODE_KEYS + 1);
        total = total.saturating_add(level.saturating_mul(INNER_BYTES));
    }
    total
}
