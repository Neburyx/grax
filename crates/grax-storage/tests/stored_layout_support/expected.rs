//! Every expected byte of the stored layout that no other test already pins, written without the
//! encoders under test.
//!
//! # What stays unchanged
//!
//! `stored_layout`, together with the tests holding the vectors named below, fails when one of
//! these differs:
//!
//! - the column families and their names, with `default` present and empty;
//! - the shape of every key and the encoding of every value and record;
//! - the `meta` row names and value widths;
//! - per-key counts (`degree`, `self_loop_degree` and the `stat_` families) leave no row at zero,
//!   while `meta` counters keep theirs;
//! - the bytewise comparator, no merge operator, no prefix extractor and no blob files;
//! - no file of Grax's own beside the engine's in the store directory.
//!
//! # Where the expected bytes are
//!
//! In this file, and for the index families in `index_rows.rs`. Vectors that other tests already
//! pinned stay in `kv/ordering_cases.rs`, `kv/rocks_impl/ordering.rs`, `kv/rocks_impl/write.rs`
//! and `kv/rocks_impl/fixtures.rs`. The order keys of property values are pinned in
//! `kv/ordering_cases.rs`; `stored_layout` stores only a few of them. Only an intended layout
//! change updates any of these.
//!
//! # Comparison with the last redb build (commit `60fb0bf`)
//!
//! Record bytes are those that build's encoder produced for the same literal inputs, and the
//! `meta` values of a fresh store and of the metadata script are those it stored. Rows that
//! changed on purpose since then are written by hand: the schema value, the engine name, the
//! created-edge counter and the degree-baseline anchor, and the removed upper-bound row is absent.
//! `stat_index_value_count` is a family that build did not have.
//!
//! redb stored native integers little-endian, so for these, parity with it is claimed for the
//! values only, and their big-endian bytes are pinned here: the keys of `nodes`, `edges`,
//! `label_rev`, `reltype_rev`, `propkey_rev`, `stat_label_count`, `stat_reltype_count`,
//! `index_next_generation` and `index_jobs`; the values of `label_fwd`, `reltype_fwd`,
//! `propkey_fwd`, `out_adj`, `in_adj`, `degree`, `self_loop_degree`, `stat_label_count`,
//! `stat_reltype_count`, `stat_index_entry_count`, `stat_index_distinct_count` and
//! `index_next_generation`.
//!
//! The same operations need not leave the same rows: a job record that a failed index still needs
//! is no longer pruned, and backfill and cleanup also end segments on a memory budget, so progress
//! rows can fall at other points.
//!
//! # What is not covered
//!
//! - engine file formats, file numbers and contents, the write-ahead log, compression, filters and
//!   block size;
//! - redb's integer bytes;
//! - behaviour, and which rows a sequence of operations leaves;
//! - layouts not listed above;
//! - a new row in an existing family written only on a path no script runs, unless it comes with a
//!   new `M_` constant in `tables.rs`;
//! - a `meta` key constant built by a macro, or declared outside `tables.rs`, which the constant
//!   scan does not see;
//! - a deleted script, or a deleted `wrote` call, which the family closure test does not see;
//! - whether a pin in [`FAMILIES`] or [`META_NAMES`] fits its entry, which is for review;
//! - a file made and removed again between two checkpoints;
//! - a file of Grax's own that has the name of an engine file;
//! - family options after each script step: they are read only from a store just created and
//!   reopened.

use std::collections::BTreeMap;

// Where each layout is pinned. `ordering`, `write` and `fixtures` are modules of this crate's
// `kv::rocks_impl`; a bare upper-case or helper name is a vector in this file, while `index_rows`,
// `records` and `adjacency` are modules beside it.
const TEXT_KEY: &str = "ordering::ordering_text_key_families_follow_utf8_scalar_order";
const INTEGER_KEY: &str =
    "ordering::ordering_nine_integer_key_families_are_big_endian_in_numeric_order";
const COMPOSITE_KEY: &str =
    "ordering::ordering_fixed_composite_families_match_field_order_and_the_shared_layout";
const PROP_INDEX_KEY: &str = "ordering::ordering_prop_index_frozen_bytes_are_the_persisted_keys";

/// The column families besides `default`: name, key pin, value pin.
pub const FAMILIES: [(&str, &str, &str); 25] = [
    ("meta", TEXT_KEY, "META_NAMES"),
    ("nodes", INTEGER_KEY, "NODE_EMPTY; records"),
    ("edges", INTEGER_KEY, "EDGE_PLAIN; records"),
    ("label_fwd", TEXT_KEY, "fixtures::samples; NAMES"),
    ("label_rev", INTEGER_KEY, "fixtures::samples; NAMES"),
    ("reltype_fwd", TEXT_KEY, "fixtures::samples; NAMES"),
    ("reltype_rev", INTEGER_KEY, "fixtures::samples; NAMES"),
    ("propkey_fwd", TEXT_KEY, "fixtures::samples; NAMES"),
    ("propkey_rev", INTEGER_KEY, "fixtures::samples; NAMES"),
    ("out_adj", COMPOSITE_KEY, "fixtures::samples; edge_rows"),
    ("in_adj", COMPOSITE_KEY, "fixtures::samples; edge_rows"),
    ("out_pair", COMPOSITE_KEY, "fixtures::samples; edge_rows"),
    ("label_index", COMPOSITE_KEY, "fixtures::samples; label_row"),
    ("degree", COMPOSITE_KEY, "fixtures::samples; edge_rows"),
    (
        "stat_label_count",
        INTEGER_KEY,
        "write::integer_key_families_are_stored_big_endian_on_disk; records",
    ),
    (
        "stat_reltype_count",
        INTEGER_KEY,
        "write::integer_key_families_are_stored_big_endian_on_disk; edge_rows",
    ),
    (
        "self_loop_degree",
        COMPOSITE_KEY,
        "fixtures::samples; adjacency",
    ),
    ("index_by_definition", COMPOSITE_KEY, "index_rows"),
    ("index_catalog", COMPOSITE_KEY, "index_rows"),
    (
        "prop_index",
        PROP_INDEX_KEY,
        "fixtures::samples; index_rows",
    ),
    (
        "index_next_generation",
        INTEGER_KEY,
        "write::integer_key_families_are_stored_big_endian_on_disk; index_rows",
    ),
    (
        "stat_index_entry_count",
        COMPOSITE_KEY,
        "fixtures::samples; index_rows",
    ),
    (
        "stat_index_distinct_count",
        COMPOSITE_KEY,
        "fixtures::samples; index_rows",
    ),
    ("index_jobs", INTEGER_KEY, "index_rows"),
    (
        "stat_index_value_count",
        "ordering::ordering_value_count_keys_follow_value_order; index_rows",
        "fixtures::samples; index_rows",
    ),
];

/// The engine's own family and the pin that it stays empty.
pub const DEFAULT_FAMILY: (&str, &str) = (
    "default",
    "write::default_family_is_empty_after_writes_deletes_and_commits_to_every_family",
);

/// Every `meta` key constant, its persisted name and where its bytes are pinned.
pub const META_NAMES: [(&str, &str, &str); 16] = [
    ("M_SCHEMA_VERSION", "schema_version", "FRESH_META"),
    ("M_UUID", "uuid", "Store::create"),
    ("M_STORAGE_ENGINE", "storage_engine", "FRESH_META"),
    ("M_COMMIT_SEQ", "commit_seq", "SEEDS; NAMES_INTERNED"),
    ("M_NEXT_NODE", "next_node_id", "SEEDS; FIRST_NODE_CREATED"),
    ("M_NEXT_EDGE", "next_edge_id", "SEEDS; EDGE_CREATED"),
    ("M_NEXT_LABEL", "next_label_id", "SEEDS; NAMES_INTERNED"),
    ("M_NEXT_RELTYPE", "next_reltype_id", "SEEDS; NAMES_INTERNED"),
    ("M_NEXT_PROPKEY", "next_propkey_id", "SEEDS; NAMES_INTERNED"),
    ("M_NEXT_INDEX", "next_index_id", "SEEDS; INDEX_REGISTERED"),
    (
        "M_NEXT_INDEX_JOB",
        "next_index_job_id",
        "SEEDS; INDEX_REGISTERED",
    ),
    ("M_NODE_COUNT", "stat_node_count", "SEEDS; NODE_DELETED"),
    ("M_EDGE_COUNT", "stat_edge_count", "SEEDS; EDGE_DELETED"),
    (
        "M_EDGES_CREATED",
        "stat_edges_created",
        "SEEDS; EDGE_CREATED",
    ),
    (
        "M_MAX_DEGREE_BASELINE",
        "stat_max_degree_baseline",
        "BASELINE",
    ),
    (
        "M_MAX_DEGREE_BASELINE_CREATED",
        "stat_max_degree_baseline_edges_created",
        "ANCHOR",
    ),
];

// First ids handed out after seeding; every byte of each differs from its neighbours.
pub const NODE: u64 = 0x0102_0304_0506_0701;
pub const EDGE: u64 = 0x1112_1314_1516_1701;
pub const LABEL: u32 = 0x0A0B_0C01;
pub const RELTYPE: u32 = 0x1A1B_1C01;
pub const PROPKEY: u32 = 0x2A2B_2C01;
pub const INDEX: u32 = 0x3A3B_3C01;
pub const JOB: u32 = 0x4A4B_4C01;

/// The `meta` rows of a new store, all 8-byte big-endian counters but the engine name. The `uuid`
/// row is the creating handle's database id and is added by the store.
pub const FRESH_META: [(&str, &[u8]); 13] = [
    ("schema_version", &[0, 0, 0, 0, 0, 0, 0, 5]),
    ("storage_engine", b"rocksdb"),
    ("commit_seq", &[0; 8]),
    ("next_node_id", &[0; 8]),
    ("next_edge_id", &[0; 8]),
    ("next_label_id", &[0; 8]),
    ("next_reltype_id", &[0; 8]),
    ("next_propkey_id", &[0; 8]),
    ("next_index_id", &[0; 8]),
    ("next_index_job_id", &[0; 8]),
    ("stat_node_count", &[0; 8]),
    ("stat_edge_count", &[0; 8]),
    ("stat_edges_created", &[0; 8]),
];

/// The counters planted before the writer script.
pub const SEEDS: [(&str, u64); 11] = [
    ("commit_seq", 0x5152_5354_5556_5701),
    ("next_node_id", NODE),
    ("next_edge_id", EDGE),
    ("next_label_id", 0x0A0B_0C01),
    ("next_reltype_id", 0x1A1B_1C01),
    ("next_propkey_id", 0x2A2B_2C01),
    ("next_index_id", 0x3A3B_3C01),
    ("next_index_job_id", 0x4A4B_4C01),
    ("stat_node_count", 0x2122_2324_2526_2701),
    ("stat_edge_count", 0x3132_3334_3536_3701),
    ("stat_edges_created", 0x4142_4344_4546_4701),
];

/// The interned names: forward family, reverse family, name, id.
pub const NAMES: [(&str, &str, &str, u32); 3] = [
    ("label_fwd", "label_rev", "A", LABEL),
    ("reltype_fwd", "reltype_rev", "R", RELTYPE),
    ("propkey_fwd", "propkey_rev", "p", PROPKEY),
];

// The `meta` counters each commit of the writer script changes, in script order.
pub const NAMES_INTERNED: [(&str, u64); 4] = [
    ("next_label_id", 0x0A0B_0C02),
    ("next_reltype_id", 0x1A1B_1C02),
    ("next_propkey_id", 0x2A2B_2C02),
    ("commit_seq", 0x5152_5354_5556_5702),
];
pub const FIRST_NODE_CREATED: [(&str, u64); 3] = [
    ("next_node_id", 0x0102_0304_0506_0702),
    ("stat_node_count", 0x2122_2324_2526_2702),
    ("commit_seq", 0x5152_5354_5556_5703),
];
pub const SECOND_NODE_CREATED: [(&str, u64); 3] = [
    ("next_node_id", 0x0102_0304_0506_0703),
    ("stat_node_count", 0x2122_2324_2526_2703),
    ("commit_seq", 0x5152_5354_5556_5704),
];
pub const EDGE_CREATED: [(&str, u64); 4] = [
    ("next_edge_id", 0x1112_1314_1516_1702),
    ("stat_edge_count", 0x3132_3334_3536_3702),
    ("stat_edges_created", 0x4142_4344_4546_4702),
    ("commit_seq", 0x5152_5354_5556_5705),
];
pub const INDEX_REGISTERED: [(&str, u64); 3] = [
    ("next_index_id", 0x3A3B_3C02),
    ("next_index_job_id", 0x4A4B_4C02),
    ("commit_seq", 0x5152_5354_5556_5706),
];
// The live count goes down; the id allocator and the created count do not.
pub const EDGE_DELETED: [(&str, u64); 2] = [
    ("stat_edge_count", 0x3132_3334_3536_3701),
    ("commit_seq", 0x5152_5354_5556_5707),
];
pub const NODE_DELETED: [(&str, u64); 2] = [
    ("stat_node_count", 0x2122_2324_2526_2702),
    ("commit_seq", 0x5152_5354_5556_5708),
];

/// A node with no label and no property.
pub const NODE_EMPTY: &str = "0000";
/// An edge of type [`RELTYPE`] from [`NODE`] to the next node, without properties.
pub const EDGE_PLAIN: &str = "818e98a8c0e0808101828e98a8c0e080810181b8ecd00100";
// Records of the record script. `NODE_EVERY_KIND` carries `[LABEL, LABEL + 1]` and one property of
// each value kind.
pub const NODE_EVERY_KIND: &str = "028198ac508298ac50080101010202ffffffffffffffffff01030300000000000000800403010000000000f87f050404c3a9007806050200ff07060202020008070201610400016b00";
pub const NODE_SECOND_LABEL: &str = "018298ac5000";
pub const NODE_BOTH_LABELS: &str = "028198ac508298ac5000";
pub const NODE_FIRST_LABEL: &str = "018198ac5000";
pub const NODE_INT_PROPERTY: &str = "018198ac5001010201";
pub const EDGE_ONE_PROPERTY: &str = "818e98a8c0e0808101828e98a8c0e080810181b8ecd00101010202";
pub const EDGE_TWO_PROPERTIES: &str =
    "818e98a8c0e0808101828e98a8c0e080810181b8ecd0010201020202040178";
pub const EDGE_SECOND_PROPERTY: &str = "818e98a8c0e0808101828e98a8c0e080810181b8ecd0010102040178";
/// Between the two bulk-ingested nodes, the third and fourth of the store.
pub const EDGE_BETWEEN_LATER_NODES: &str = "838e98a8c0e0808101848e98a8c0e080810181b8ecd00100";
/// From [`NODE`] to itself.
pub const EDGE_LOOP: &str = "818e98a8c0e0808101818e98a8c0e080810181b8ecd00100";

// Records of the index scripts, each with one indexed property.
pub const NODE_INDEXED_INT: &str = "018198ac500181d8acd1020202";
pub const NODE_INDEXED_BOOL: &str = "018198ac500181d8acd1020101";
pub const NODE_INDEXED_STR: &str = "018198ac500181d8acd10204026100";
pub const NODE_UNLABELLED_BOOL: &str = "000181d8acd1020101";
pub const NODE_BYTES_SECOND_LABEL: &str = "018298ac500181d8acd102050101";
pub const NODE_BYTES_THIRD_LABEL: &str = "018398ac500181d8acd102050102";

// The degree baseline: the anchor is five created edges behind, so the bound is baseline + 10.
// The two counts straddle a 32-bit boundary, so a reader that narrows them cannot agree.
pub const BASELINE: u64 = 0x1112_1314_1516_1718;
pub const CREATED: u64 = 0x4142_4344_0000_0002;
pub const ANCHOR: u64 = 0x4142_4343_FFFF_FFFD;
pub const DEGREE_BOUND: u64 = 0x1112_1314_1516_1722;

pub fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

fn joined(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

/// `out_adj` and `in_adj` keys: node, type, edge.
pub fn adjacency_key(node: u64, ty: u32, edge: u64) -> Vec<u8> {
    joined(&[&node.to_be_bytes(), &ty.to_be_bytes(), &edge.to_be_bytes()])
}

/// `out_pair` key: source, destination, type, edge.
pub fn pair_key(source: u64, destination: u64, ty: u32, edge: u64) -> Vec<u8> {
    joined(&[
        &source.to_be_bytes(),
        &destination.to_be_bytes(),
        &ty.to_be_bytes(),
        &edge.to_be_bytes(),
    ])
}

/// `degree` key: node, direction (0 out, 1 in), type.
pub fn degree_key(node: u64, direction: u8, ty: u32) -> Vec<u8> {
    joined(&[&node.to_be_bytes(), &[direction], &ty.to_be_bytes()])
}

/// An expected row: family, key, value.
pub type Row = (&'static str, Vec<u8>, Vec<u8>);

pub fn row(family: &'static str, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Row {
    (family, key.into(), value.into())
}

/// A label-less, property-less node.
pub fn node_row(node: u64) -> Row {
    row("nodes", node.to_be_bytes(), hex(NODE_EMPTY))
}

/// Both dictionary rows of each interned name.
pub fn name_rows() -> Vec<Row> {
    NAMES
        .iter()
        .flat_map(|&(forward, reverse, name, id)| {
            [
                row(forward, name.as_bytes(), id.to_be_bytes()),
                row(reverse, id.to_be_bytes(), name.as_bytes()),
            ]
        })
        .collect()
}

/// The rows of edge `edge` of type [`RELTYPE`], without its counters.
pub fn adjacency_rows(edge: u64, source: u64, destination: u64, record: &str) -> [Row; 4] {
    [
        row("edges", edge.to_be_bytes(), hex(record)),
        row(
            "out_adj",
            adjacency_key(source, RELTYPE, edge),
            destination.to_be_bytes(),
        ),
        row(
            "in_adj",
            adjacency_key(destination, RELTYPE, edge),
            source.to_be_bytes(),
        ),
        row("out_pair", pair_key(source, destination, RELTYPE, edge), []),
    ]
}

/// What edge [`EDGE`] from [`NODE`] to the next node adds to a store without edges.
pub fn edge_rows() -> Vec<Row> {
    let one = 1u64.to_be_bytes();
    let mut rows = adjacency_rows(EDGE, NODE, NODE + 1, EDGE_PLAIN).to_vec();
    rows.extend([
        row("degree", degree_key(NODE, 0, RELTYPE), one),
        row("degree", degree_key(NODE + 1, 1, RELTYPE), one),
        row("stat_reltype_count", RELTYPE.to_be_bytes(), one),
    ]);
    rows
}

/// The `label_index` row of `node`.
pub fn label_row(label: u32, node: u64) -> Row {
    row(
        "label_index",
        [&label.to_be_bytes()[..], &node.to_be_bytes()].concat(),
        [],
    )
}

/// `self_loop_degree` key: node, type.
pub fn self_loop_key(node: u64, ty: u32) -> Vec<u8> {
    joined(&[&node.to_be_bytes(), &ty.to_be_bytes()])
}

/// Expected rows of every family. Adding, altering and removing a row each require its earlier
/// state; a count is set to a stated value.
pub struct Rows(pub BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>>);

impl Rows {
    pub fn empty() -> Self {
        Self(
            FAMILIES
                .iter()
                .map(|(name, ..)| ((*name).to_owned(), BTreeMap::new()))
                .collect(),
        )
    }

    fn family(&mut self, name: &str) -> &mut BTreeMap<Vec<u8>, Vec<u8>> {
        self.0.get_mut(name).expect("a listed family")
    }

    pub fn add(&mut self, family: &str, key: &[u8], value: &[u8]) {
        let before = self.family(family).insert(key.to_vec(), value.to_vec());
        assert!(before.is_none(), "{family}: the row is already expected");
    }

    pub fn alter(&mut self, family: &str, key: &[u8], value: &[u8]) {
        let before = self.family(family).insert(key.to_vec(), value.to_vec());
        assert!(before.is_some(), "{family}: no row to alter");
    }

    pub fn remove(&mut self, family: &str, key: &[u8]) {
        let before = self.family(family).remove(key);
        assert!(before.is_some(), "{family}: no row to remove");
    }

    pub fn add_all(&mut self, rows: &[Row]) {
        for (family, key, value) in rows {
            self.add(family, key, value);
        }
    }

    pub fn remove_all(&mut self, rows: &[Row]) {
        for (family, key, _) in rows {
            self.remove(family, key);
        }
    }

    pub fn alter_all(&mut self, rows: &[Row]) {
        for (family, key, value) in rows {
            self.alter(family, key, value);
        }
    }

    /// Sets a `u64` count, which has no row at zero; removing one requires the row.
    pub fn count(&mut self, family: &str, key: &[u8], value: u64) {
        if value == 0 {
            self.remove(family, key);
        } else {
            self.family(family)
                .insert(key.to_vec(), value.to_be_bytes().to_vec());
        }
    }

    /// One commit: moves the named `meta` counters by the given steps and `commit_seq` by one.
    pub fn commit(&mut self, steps: &[(&str, i64)]) {
        for &(name, step) in steps.iter().chain(&[("commit_seq", 1)]) {
            let row = &self.0["meta"][name.as_bytes()];
            let before = u64::from_be_bytes(row.as_slice().try_into().expect("a counter"));
            let after = before.checked_add_signed(step).expect("in range");
            self.counters(&[(name, after)]);
        }
    }

    /// Alters `meta` counters.
    pub fn counters(&mut self, changes: &[(&str, u64)]) {
        for (name, value) in changes {
            self.alter("meta", name.as_bytes(), &value.to_be_bytes());
        }
    }
}
