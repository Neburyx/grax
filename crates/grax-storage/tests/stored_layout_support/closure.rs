//! Which families each script writes and compares, and that every pin in the inventory names
//! something that exists.
//!
//! Each script checks its own list against the families it changed. The closure test reads only
//! the lists and runs no script, so it cannot tell that a script, or its `wrote` call, was
//! removed; that is for review.

use std::collections::BTreeSet;

use super::expected::{DEFAULT_FAMILY, FAMILIES, META_NAMES};

pub const METADATA_SCRIPT: [&str; 18] = [
    "meta",
    "nodes",
    "edges",
    "label_fwd",
    "label_rev",
    "reltype_fwd",
    "reltype_rev",
    "propkey_fwd",
    "propkey_rev",
    "out_adj",
    "in_adj",
    "out_pair",
    "degree",
    "stat_reltype_count",
    "index_by_definition",
    "index_catalog",
    "index_next_generation",
    "index_jobs",
];
pub const RECORD_SCRIPT: [&str; 16] = [
    "meta",
    "nodes",
    "edges",
    "label_fwd",
    "label_rev",
    "reltype_fwd",
    "reltype_rev",
    "propkey_fwd",
    "propkey_rev",
    "out_adj",
    "in_adj",
    "out_pair",
    "label_index",
    "degree",
    "stat_label_count",
    "stat_reltype_count",
];
pub const ADJACENCY_SCRIPT: [&str; 11] = [
    "meta",
    "nodes",
    "edges",
    "out_adj",
    "in_adj",
    "out_pair",
    "label_index",
    "degree",
    "stat_label_count",
    "stat_reltype_count",
    "self_loop_degree",
];
pub const LIFECYCLE_SCRIPT: [&str; 12] = [
    "meta",
    "nodes",
    "label_index",
    "stat_label_count",
    "index_by_definition",
    "index_catalog",
    "prop_index",
    "index_next_generation",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_jobs",
    "stat_index_value_count",
];
pub const ENTRY_SCRIPT: [&str; 12] = LIFECYCLE_SCRIPT;

/// Whether `pin` names something: `module::item`, or the bare name of a vector, a helper or a
/// script module of this guard. This catches a renamed or removed pin; whether the pin fits its
/// family is for review.
fn resolves(pin: &str) -> bool {
    let guard = [
        include_str!("expected.rs"),
        include_str!("index_rows.rs"),
        include_str!("mod.rs"),
    ];
    let (sources, item): (&[&str], &str) = match pin.split_once("::") {
        Some(("ordering", item)) => (&[include_str!("../../src/kv/rocks_impl/ordering.rs")], item),
        Some(("write", item)) => (&[include_str!("../../src/kv/rocks_impl/write.rs")], item),
        Some(("fixtures", item)) => (&[include_str!("../../src/kv/rocks_impl/fixtures.rs")], item),
        Some(("Store", item)) => (&guard[2..], item),
        Some(_) => return false,
        None => (&guard, pin),
    };
    let definitions = [
        format!("fn {item}("),
        format!("const {item}:"),
        format!("pub mod {item};"),
    ];
    sources
        .iter()
        .any(|source| definitions.iter().any(|found| source.contains(found)))
}

#[test]
fn every_family_is_written_by_a_script_and_every_pin_exists() {
    let scripts: [&[&str]; 5] = [
        &METADATA_SCRIPT,
        &RECORD_SCRIPT,
        &ADJACENCY_SCRIPT,
        &LIFECYCLE_SCRIPT,
        &ENTRY_SCRIPT,
    ];
    let written: BTreeSet<&str> = scripts.concat().into_iter().collect();
    let listed: BTreeSet<&str> = FAMILIES.iter().map(|(name, ..)| *name).collect();
    assert_eq!(written, listed, "a family no script writes");

    let family_pins = FAMILIES.iter().flat_map(|(_, key, value)| [*key, *value]);
    let meta_pins = META_NAMES.iter().map(|(_, _, pin)| *pin);
    for pins in family_pins.chain(meta_pins).chain([DEFAULT_FAMILY.1]) {
        for pin in pins.split("; ") {
            assert!(resolves(pin), "the pin `{pin}` names nothing");
        }
    }
    assert!(!resolves("fixtures::no_such_item"));
    assert!(!resolves("NO_SUCH_VECTOR"));
}
