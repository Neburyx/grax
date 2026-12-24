//! The stored layout: what each operation leaves on disk, byte for byte.
//!
//! A failure here means the persisted format changed. It is changed only on purpose, and then the
//! expected bytes change with it.

#![forbid(unsafe_code)]

mod stored_layout_support;

use std::collections::BTreeMap;

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, RelTypeId};
use grax_storage::StorageError;
use stored_layout_support::closure::METADATA_SCRIPT;
use stored_layout_support::constants::meta_constants;
use stored_layout_support::expected::*;
use stored_layout_support::index_rows::index_rows;
use stored_layout_support::{differences, observed, Store};

#[test]
fn metadata_constants_are_the_listed_names() {
    let mut found = meta_constants(include_str!("../src/tables.rs"));
    found.sort();
    let mut listed: Vec<(String, String)> = META_NAMES
        .iter()
        .map(|(name, value, _)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    listed.sort();
    assert_eq!(found, listed, "stored layout drift in the `meta` key names");
}

#[test]
fn the_constant_scan_reads_code_and_only_code() {
    let source = r##"
        pub const /* reason */ M_SPLIT: &str = "split";
        /* const M_BLOCK: &str = "block"; /* nested */ const M_NESTED: &str = "nested"; */
        // const M_LINE: &str = "line";
        const r#M_RAW: &str = r#"raw"#;
        const QUOTED: &str = "const M_QUOTED: &str = \"quoted\";";
        const MARK: char = '"';
        pub(in crate) const
            M_WRAPPED: &'static str =
                "wrapped";
        const M_ALIAS: &str = M_WRAPPED;
        const M_TYPED: Name<[u8; 4]> = "typed";
    "##;
    let found = meta_constants(source);
    let found: Vec<(&str, &str)> = found.iter().map(|(n, v)| (&**n, &**v)).collect();
    assert_eq!(
        found,
        [
            ("M_SPLIT", "split"),
            ("M_RAW", "raw"),
            ("M_WRAPPED", "wrapped"),
            ("M_ALIAS", "not a string literal"),
            ("M_TYPED", "typed"),
        ]
    );
}

/// Each of these spells the listed string somewhere but does not have it as its value.
#[test]
fn the_constant_scan_accepts_only_a_lone_literal_value() {
    let source = r##"
        const M_BLOCK: &str = { let _ = "uuid"; "changed" };
        const M_PARENS: &str = ("uuid");
        const M_MACRO: &str = concat!("uuid", "");
        const M_CAST: &str = "uuid" as &str;
        const M_COMPARE: bool = "changed" != "uuid";
        const M_REFERENCE: &&str = &"uuid";
        const M_BYTES: &[u8] = b"uuid";
        const M_SIZED: [&str; 1] = ["uuid"];
        const M_BRANCH: &str = if true { "changed" } else { "uuid" };
        const M_METHOD: &str = "uuid".trim_start_matches('u');
        const M_RAW_BYTES: &[u8] = br"uuid";
        const M_RAW_C: &CStr = cr"uuid";
        const M_OPEN: &str = "uuid"
    "##;
    let found = meta_constants(source);
    let names: Vec<&str> = found.iter().map(|(name, _)| &**name).collect();
    assert_eq!(
        names,
        [
            "M_BLOCK",
            "M_PARENS",
            "M_MACRO",
            "M_CAST",
            "M_COMPARE",
            "M_REFERENCE",
            "M_BYTES",
            "M_SIZED",
            "M_BRANCH",
            "M_METHOD",
            "M_RAW_BYTES",
            "M_RAW_C",
            "M_OPEN",
        ]
    );
    for (name, value) in &found {
        assert_eq!(value, "not a string literal", "{name}");
    }
}

/// A direction mark separates words, and a combining mark belongs to the name it follows.
#[test]
fn the_constant_scan_reads_a_non_ascii_name_whole() {
    assert_eq!(
        meta_constants("const\u{200E}M_MARKED\u{338}: &str = \"marked\";"),
        [("M_MARKED\u{338}".to_owned(), "marked".to_owned())]
    );
}

#[test]
fn the_constant_scan_skips_generic_parameters_and_pointer_types() {
    let source = r##"
        struct Ring<const M_LEN: usize, const M_CAP: usize = 4>;
        fn first<T, const M_N: usize>(values: [T; M_N]) {}
        fn read(at: *const M_Kind) {}
        const QUOTES: [char; 2] = ['\'','"'];
        const M_AFTER: &str = "after";
    "##;
    assert_eq!(
        meta_constants(source),
        [("M_AFTER".to_owned(), "after".to_owned())]
    );
}

#[test]
fn a_repeated_or_absent_family_or_key_is_reported() {
    let row = |value: u8| (vec![1], vec![value]);
    let (found, lines) = observed(vec![
        ("nodes", vec![row(9), row(2)]),
        ("edges", Vec::new()),
        ("edges", Vec::new()),
    ]);
    assert_eq!(
        lines,
        [
            "stored layout drift in family `nodes`: key [01] is read twice, [09] then [02]",
            "stored layout drift: family `edges` is read twice",
        ]
    );

    let mut expected = Rows::empty();
    expected.add("nodes", &[1], &[2]);
    let drift = differences(&expected, &found);
    assert_eq!(drift.len(), FAMILIES.len() - 2);
    assert!(drift.contains(&"stored layout drift: family `meta` is missing".to_owned()));
}

#[test]
fn a_row_in_the_default_family_is_reported_with_its_bytes() {
    let mut store = Store::create();
    store.plant_default(&[0xAB], &[0xCD]);
    assert_eq!(
        store.drift(),
        ["stored layout drift in family `default`: key [ab], expected no row, found [cd]"]
    );
    store.remove_default(&[0xAB]);
}

#[test]
fn a_fresh_store_holds_exactly_the_expected_rows() {
    let mut store = Store::create();
    store.check("fresh");
    store.check("reopened");
}

/// Each writer of a `meta` counter, allocations and both decrements included, on counters whose
/// bytes all differ.
#[test]
fn each_metadata_writer_stores_the_recorded_bytes() {
    let mut store = Store::seeded();

    let txn = store.db().begin_write().unwrap();
    assert_eq!(txn.intern_label("A").unwrap(), LabelId(LABEL));
    assert_eq!(txn.intern_reltype("R").unwrap(), RelTypeId(RELTYPE));
    assert_eq!(txn.intern_propkey("p").unwrap(), PropKeyId(PROPKEY));
    txn.commit().unwrap();
    store.rows.add_all(&name_rows());
    store.rows.counters(&NAMES_INTERNED);
    store.check("names interned");

    for (node, counters) in [(NODE, FIRST_NODE_CREATED), (NODE + 1, SECOND_NODE_CREATED)] {
        let made = store.db().create_node(Vec::new(), BTreeMap::new()).unwrap();
        assert_eq!(made, NodeId(node));
        store.rows.add_all(&[node_row(node)]);
        store.rows.counters(&counters);
        store.check("node created");
    }

    let (source, destination) = (NODE, NODE + 1);
    let made = store
        .db()
        .create_edge(
            NodeId(source),
            NodeId(destination),
            RelTypeId(RELTYPE),
            BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(made, EdgeId(EDGE));
    store.rows.add_all(&edge_rows());
    store.rows.counters(&EDGE_CREATED);
    store.check("edge created");

    let job = store
        .db()
        .create_index(LabelId(LABEL), PropKeyId(PROPKEY))
        .unwrap();
    assert_eq!(job.get(), JOB);
    store.rows.add_all(&index_rows());
    store.rows.counters(&INDEX_REGISTERED);
    store.check("index registered");

    store.db().delete_edge(EdgeId(EDGE)).unwrap();
    store.rows.remove_all(&edge_rows());
    store.rows.counters(&EDGE_DELETED);
    store.check("edge deleted");

    store.db().delete_node(NodeId(destination)).unwrap();
    store.rows.remove_all(&[node_row(destination)]);
    store.rows.counters(&NODE_DELETED);
    store.check("node deleted");

    store.wrote(&METADATA_SCRIPT);
}

/// No production operation writes the two baseline rows, so they are planted under their literal
/// names and read back through the public bound.
#[test]
fn degree_baseline_rows_are_read_under_their_names_and_kept() {
    let mut store = Store::create();
    assert_eq!(store.db().max_degree_upper_bound().unwrap(), 0);

    store.plant_meta(&[
        ("stat_max_degree_baseline", BASELINE),
        ("stat_max_degree_baseline_edges_created", ANCHOR),
        ("stat_edges_created", CREATED),
    ]);
    store
        .rows
        .add("meta", b"stat_max_degree_baseline", &BASELINE.to_be_bytes());
    store.rows.add(
        "meta",
        b"stat_max_degree_baseline_edges_created",
        &ANCHOR.to_be_bytes(),
    );
    store.rows.counters(&[("stat_edges_created", CREATED)]);

    assert_eq!(store.db().max_degree_upper_bound().unwrap(), DEGREE_BOUND);
    store.check("baseline planted");
    assert_eq!(store.db().max_degree_upper_bound().unwrap(), DEGREE_BOUND);
    store.check("reopened");
}

#[test]
fn a_degree_baseline_row_of_the_wrong_width_is_rejected() {
    for name in [
        "stat_max_degree_baseline",
        "stat_max_degree_baseline_edges_created",
    ] {
        for value in [&[0; 4][..], &[0; 9][..]] {
            let mut store = Store::create();
            store.plant_meta_bytes(name, value);
            match store.db().max_degree_upper_bound() {
                Err(StorageError::Corrupt(message)) => {
                    assert_eq!(message, format!("meta[{name}] not 8 bytes"));
                }
                other => panic!("{name}, {} bytes: {other:?}", value.len()),
            }
        }
    }
}
