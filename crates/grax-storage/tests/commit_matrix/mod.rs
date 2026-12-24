//! Whole-store row comparison shared by the commit tests: the rows of every family before and
//! after a change, and the exact set of rows that change must add, remove or alter.

#![allow(dead_code)]

pub mod failure;
#[cfg(unix)]
pub mod process;
pub mod sets;

use std::collections::BTreeMap;

/// Every family's name and its `(key, value)` rows, as `Database::store_rows_for_test` returns them.
pub type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// `(family, key, old value, new value)`
pub type Altered = (&'static str, Vec<u8>, Vec<u8>, Vec<u8>);

/// The difference between two stores of rows, every entry sorted by family then key. A row that is
/// not listed is unchanged.
#[derive(Debug, Default, PartialEq)]
pub struct Change {
    /// `(family, key, value)`
    pub added: Vec<(&'static str, Vec<u8>, Vec<u8>)>,
    /// `(family, key, old value)`
    pub removed: Vec<(&'static str, Vec<u8>, Vec<u8>)>,
    /// `(family, key, old value, new value)`
    pub changed: Vec<Altered>,
}

impl Change {
    pub fn add(mut self, family: &'static str, key: &[u8], value: &[u8]) -> Self {
        self.added.push((family, key.to_vec(), value.to_vec()));
        self
    }

    pub fn remove(mut self, family: &'static str, key: &[u8], old: &[u8]) -> Self {
        self.removed.push((family, key.to_vec(), old.to_vec()));
        self
    }

    pub fn alter(mut self, family: &'static str, key: &[u8], old: &[u8], new: &[u8]) -> Self {
        self.changed
            .push((family, key.to_vec(), old.to_vec(), new.to_vec()));
        self
    }

    /// The same change with every list sorted, so an expectation can be written in any order.
    pub fn sorted(mut self) -> Self {
        self.added.sort();
        self.removed.sort();
        self.changed.sort();
        self
    }
}

/// The 25 families, spelled out here and not taken from the store.
pub const FAMILIES: [&str; 25] = [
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
    "self_loop_degree",
    "index_by_definition",
    "index_catalog",
    "prop_index",
    "index_next_generation",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_jobs",
    "stat_index_value_count",
];

/// The observation covers exactly the 25 families, in order.
pub fn assert_inventory(rows: &Rows) {
    assert_eq!(
        rows.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        FAMILIES
    );
}

/// What differs between `before` and `after`, over every family.
pub fn diff(before: &Rows, after: &Rows) -> Change {
    assert_eq!(
        before.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        after.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        "the same families in the same order"
    );
    let mut change = Change::default();
    for ((family, old), (_, new)) in before.iter().zip(after) {
        let old: BTreeMap<_, _> = old.iter().cloned().collect();
        let new: BTreeMap<_, _> = new.iter().cloned().collect();
        for (key, value) in &new {
            match old.get(key) {
                None => change.added.push((*family, key.clone(), value.clone())),
                Some(prior) if prior != value => {
                    change
                        .changed
                        .push((*family, key.clone(), prior.clone(), value.clone()))
                }
                Some(_) => {}
            }
        }
        for (key, value) in old.iter().filter(|(key, _)| !new.contains_key(*key)) {
            change.removed.push((*family, key.clone(), value.clone()));
        }
    }
    change.sorted()
}

/// A counter or id as the meta family stores it.
pub fn be8(value: u64) -> [u8; 8] {
    value.to_be_bytes()
}

pub fn be4(value: u32) -> [u8; 4] {
    value.to_be_bytes()
}
