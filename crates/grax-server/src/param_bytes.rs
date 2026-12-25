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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use grax_wire::{convert_wire_params, WireCell};

    use super::*;

    /// Checks the estimate of `cell`, as the one parameter `p` of a request, against `counted`:
    /// the bytes a counting global allocator saw held after `convert_wire_params`, on a 64-bit
    /// build with the pinned toolchain. Such an allocator needs `unsafe`, which this crate forbids,
    /// so the figures are recorded here. A change of toolchain or of how parameters are built
    /// calls for counting them again.
    fn check(shape: &str, cell: WireCell, counted: usize) {
        let params = convert_wire_params(&BTreeMap::from([("p".to_owned(), cell)])).expect(shape);
        let estimate = param_bytes(&params);
        assert!(
            (counted..=2 * counted).contains(&estimate),
            "{shape}: estimated {estimate}, counted {counted}"
        );
    }

    fn map(entries: usize) -> WireCell {
        WireCell::Map(
            (0..entries)
                .map(|i| (format!("k{i:05}"), WireCell::Int(1)))
                .collect(),
        )
    }

    fn list(item: WireCell, len: usize) -> WireCell {
        WireCell::List(vec![item; len])
    }

    #[test]
    fn the_estimate_is_at_least_what_is_held_and_at_most_twice_it() {
        let one_entry = WireCell::Map(BTreeMap::from([("a".to_owned(), WireCell::Int(1))]));
        let nested = (0..8).fold(WireCell::Int(1), |cell, _| list(cell, 1));
        check("one one-entry map", one_entry.clone(), 871);
        check("one-entry maps", list(one_entry, 1000), 665_238);
        check("nested one-element lists", list(nested, 1000), 288_238);
        check(
            "short strings",
            list(WireCell::Str("ab".into()), 1000),
            34_238,
        );
        check("integers", list(WireCell::Int(1), 1025), 33_038);
        check("empty maps", list(map(0), 1000), 32_238);
        // Either side of where a map takes another node.
        for (entries, counted) in [
            (11, 936),
            (12, 2_302),
            (23, 2_368),
            (24, 3_006),
            (143, 9_408),
            (144, 11_502),
            (100_000, 6_419_878),
        ] {
            check("one map", map(entries), counted);
        }
    }

    #[test]
    fn the_estimate_covers_the_table_of_many_parameters() {
        for (names, counted) in [(3, 242), (7, 478), (8, 936), (29, 3_733), (1000, 120_634)] {
            let wire = (0..names)
                .map(|i| (format!("p{i}"), WireCell::Int(1)))
                .collect();
            let estimate = param_bytes(&convert_wire_params(&wire).expect("integers"));
            assert!(
                (counted..=2 * counted).contains(&estimate),
                "{names} parameters: estimated {estimate}, counted {counted}"
            );
        }
    }

    #[test]
    fn a_list_parameter_is_built_without_spare_capacity() {
        let wire = BTreeMap::from([("p".to_owned(), list(WireCell::Int(1), 1025))]);
        let params = convert_wire_params(&wire).expect("integers");
        let Value::List(items) = &params["p"] else {
            panic!("a list")
        };
        assert_eq!(items.capacity(), 1025);
    }
}
