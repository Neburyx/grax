//! Criteria 2a-ii and 2b: `from_json` decodes cells, entity envelopes included, strictly and
//! round-trips them byte-exact (spec :8-73).

use std::collections::BTreeMap;
use std::path::PathBuf;

use grax_core::{DatabaseId, EdgeId, NodeId};
use grax_wire::{from_json, to_json, WireCell, WireEdge, WireError, WireNode, WirePath};
use proptest::prelude::*;
use serde::{Deserialize, Serialize, Serializer};

fn map(entries: &[(&str, WireCell)]) -> WireCell {
    WireCell::Map(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

fn str_cell(s: &str) -> WireCell {
    WireCell::Str(s.to_owned())
}

const DB: DatabaseId = DatabaseId(0x1234);

fn node(id: u64, labels: &[&str], props: &[(&str, WireCell)]) -> WireCell {
    WireCell::Node(WireNode {
        db: DB,
        id: NodeId(id),
        labels: labels.iter().map(|l| (*l).to_owned()).collect(),
        props: props_of(props),
    })
}

fn edge(id: u64, ty: &str, src: u64, dst: u64, props: &[(&str, WireCell)]) -> WireCell {
    WireCell::Edge(WireEdge {
        db: DB,
        id: EdgeId(id),
        ty: ty.to_owned(),
        src: NodeId(src),
        dst: NodeId(dst),
        props: props_of(props),
    })
}

fn path(nodes: &[u64], edges: &[u64]) -> WireCell {
    WireCell::Path(WirePath {
        db: DB,
        nodes: nodes.iter().copied().map(NodeId).collect(),
        edges: edges.iter().copied().map(EdgeId).collect(),
    })
}

fn props_of(entries: &[(&str, WireCell)]) -> BTreeMap<String, WireCell> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.clone()))
        .collect()
}

fn assert_round_trips(cases: &[(&str, WireCell)]) {
    for (json, cell) in cases {
        let decoded = from_json::<WireCell>(json).unwrap_or_else(|e| panic!("{json}: {e:?}"));
        assert_eq!(&decoded, cell, "{json}");
        assert_eq!(to_json(&decoded).unwrap(), *json);
    }
}

fn assert_rejects(cases: &[(&str, WireError)]) {
    for (json, expected) in cases {
        assert_eq!(
            from_json::<WireCell>(json).unwrap_err(),
            *expected,
            "{json}"
        );
    }
}

/// `depth` nested `map` escapes around `0`: two JSON objects per cell level.
fn nested_map_escapes(depth: usize) -> (String, WireCell) {
    let mut json = "0".to_owned();
    let mut cell = WireCell::Int(0);
    for _ in 0..depth {
        json = format!(r#"{{"$grax":"map","v":{{"$grax-k":{json}}}}}"#);
        cell = map(&[("$grax-k", cell)]);
    }
    (json, cell)
}

/// `depth` nested nodes, each holding the next in `props.p`, around `0`: three JSON objects per
/// cell level.
fn nested_nodes(depth: usize) -> (String, WireCell) {
    let mut json = "0".to_owned();
    let mut cell = WireCell::Int(0);
    for _ in 0..depth {
        json = format!(
            r#"{{"$grax":"node","v":{{"db":"00000000000000000000000000001234","id":"1","labels":[],"props":{{"p":{json}}}}}}}"#
        );
        cell = node(1, &[], &[("p", cell)]);
    }
    (json, cell)
}

const SPEC_NODE: &str = r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"age":36,"name":"Ada"}}}"#;
const SPEC_EDGE: &str = r#"{"$grax":"edge","v":{"db":"00000000000000000000000000001234","id":"5","type":"KNOWS","src":"42","dst":"43","props":{"since":2026}}}"#;
const SPEC_PATH: &str = r#"{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42","43"],"edges":["5"]}}"#;
const SPEC_COLLECT: &str = r#"[{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}},{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"43","labels":["Person"],"props":{"name":"Grace"}}}]"#;

#[test]
fn spec_entity_examples_round_trip_byte_exact() {
    let spec_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/wire-format.md");
    let spec = std::fs::read_to_string(&spec_path).unwrap();
    for literal in [SPEC_NODE, SPEC_EDGE, SPEC_PATH, SPEC_COLLECT] {
        assert!(spec.contains(literal), "not in the spec: {literal}");
    }
    assert_round_trips(&[
        (
            SPEC_NODE,
            node(
                42,
                &["Person"],
                &[("age", WireCell::Int(36)), ("name", str_cell("Ada"))],
            ),
        ),
        (
            SPEC_EDGE,
            edge(5, "KNOWS", 42, 43, &[("since", WireCell::Int(2026))]),
        ),
        (SPEC_PATH, path(&[42, 43], &[5])),
        (
            SPEC_COLLECT,
            WireCell::List(vec![
                node(42, &["Person"], &[("name", str_cell("Ada"))]),
                node(43, &["Person"], &[("name", str_cell("Grace"))]),
            ]),
        ),
    ]);
}

#[test]
fn phase5_gate_entity_rows_round_trip() {
    // grax-server/tests/phase5_gate.rs:913-924 and the `resultcell_json` array at :837.
    let ada = node(42, &["Person"], &[("name", str_cell("Ada"))]);
    let knows = edge(5, "KNOWS", 42, 43, &[("since", WireCell::Int(2026))]);
    let route = path(&[42, 43], &[5]);
    let ada_json = r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}}"#;
    let matrix = format!(
        r#"[null,true,7,1.5,"plain",{{"$grax":"bytes","v":"AAEC/w=="}},{ada_json},{SPEC_EDGE},{SPEC_PATH},[{ada_json}]]"#
    );
    assert_round_trips(&[
        (ada_json, ada.clone()),
        (SPEC_EDGE, knows.clone()),
        (SPEC_PATH, route.clone()),
        (
            matrix.as_str(),
            WireCell::List(vec![
                WireCell::Null,
                WireCell::Bool(true),
                WireCell::Int(7),
                WireCell::Float(1.5),
                str_cell("plain"),
                WireCell::Bytes(vec![0, 1, 2, 255]),
                ada.clone(),
                knows,
                route,
                WireCell::List(vec![ada]),
            ]),
        ),
    ]);
}

/// Every `<ID>` site holding `id`: a node's `id`, an edge's `src`, a path's `nodes` and `edges`.
fn id_sites(id: &str) -> [String; 4] {
    let db = r#""db":"00000000000000000000000000001234""#;
    [
        format!(r#"{{"$grax":"node","v":{{{db},"id":{id},"labels":[],"props":{{}}}}}}"#),
        format!(
            r#"{{"$grax":"edge","v":{{{db},"id":"1","type":"T","src":{id},"dst":"2","props":{{}}}}}}"#
        ),
        format!(r#"{{"$grax":"path","v":{{{db},"nodes":[{id}],"edges":[]}}}}"#),
        format!(r#"{{"$grax":"path","v":{{{db},"nodes":["1","2"],"edges":[{id}]}}}}"#),
    ]
}

fn db_site(db: &str) -> String {
    format!(r#"{{"$grax":"path","v":{{"db":{db},"nodes":["1"],"edges":[]}}}}"#)
}

#[test]
fn entity_identifier_faults() {
    for id in [
        r#""042""#,
        r#""+42""#,
        r#""-1""#,
        r#""""#,
        r#""4 2""#,
        r#"" 42""#,
        r#""18446744073709551616""#,
        "42",
        "null",
    ] {
        for json in id_sites(id) {
            assert_eq!(
                from_json::<WireCell>(&json).unwrap_err(),
                WireError::InvalidEntity,
                "{json}"
            );
        }
    }
    for db in [
        r#""0000000000000000000000000000ABCD""#,
        r#""0000000000000000000000000001234""#,
        r#""000000000000000000000000000001234""#,
        r#""00000000-0000-0000-0000-000000001234""#,
        r#""0x000000000000000000000000001234""#,
        r#""+0000000000000000000000000001234""#,
        r#""000000000000000000000000000012g4""#,
        "4660",
    ] {
        let json = db_site(db);
        assert_eq!(
            from_json::<WireCell>(&json).unwrap_err(),
            WireError::InvalidEntity,
            "{json}"
        );
    }

    for id in [r#""0""#, r#""18446744073709551615""#] {
        let [node_json, edge_json, path_json, _] = id_sites(id);
        for json in [node_json, edge_json, path_json] {
            let cell = from_json::<WireCell>(&json).unwrap();
            assert_eq!(to_json(&cell).unwrap(), json);
        }
    }
    let max_db = db_site(r#""ffffffffffffffffffffffffffffffff""#);
    let decoded = from_json::<WireCell>(&max_db).unwrap();
    assert_eq!(
        decoded,
        WireCell::Path(WirePath {
            db: DatabaseId(u128::MAX),
            nodes: vec![NodeId(1)],
            edges: vec![],
        })
    );
    assert_eq!(to_json(&decoded).unwrap(), max_db);
}

#[test]
fn entity_payload_member_faults() {
    let db = r#""db":"00000000000000000000000000001234""#;
    let node_with = |members: &str| format!(r#"{{"$grax":"node","v":{{{db},{members}}}}}"#);
    let edge_with = |members: &str| format!(r#"{{"$grax":"edge","v":{{{db},{members}}}}}"#);
    let path_with = |members: &str| format!(r#"{{"$grax":"path","v":{{{db},{members}}}}}"#);
    let cases = [
        // Duplicate members and duplicate property keys.
        (
            node_with(r#""id":"1","id":"1","labels":[],"props":{}"#),
            WireError::DuplicateKey,
        ),
        (
            edge_with(r#""id":"1","type":"T","type":"T","src":"1","dst":"2","props":{}"#),
            WireError::DuplicateKey,
        ),
        (
            path_with(r#""nodes":["1"],"nodes":["1"],"edges":[]"#),
            WireError::DuplicateKey,
        ),
        (
            node_with(r#""id":"1","labels":[],"props":{"a":1,"a":2}"#),
            WireError::DuplicateKey,
        ),
        // Extra and missing members.
        (
            node_with(r#""id":"1","labels":[],"props":{},"x":0"#),
            WireError::InvalidEntity,
        ),
        (
            node_with(r#""id":"1","labels":[]"#),
            WireError::InvalidEntity,
        ),
        (
            node_with(r#""id":"1","labels":[],"prop":{}"#),
            WireError::InvalidEntity,
        ),
        (
            edge_with(r#""id":"1","type":"T","src":"1","dst":"2","props":{},"x":0"#),
            WireError::InvalidEntity,
        ),
        (
            edge_with(r#""id":"1","src":"1","dst":"2","props":{}"#),
            WireError::InvalidEntity,
        ),
        (
            path_with(r#""nodes":["1"],"edges":[],"x":0"#),
            WireError::InvalidEntity,
        ),
        (path_with(r#""nodes":["1"]"#), WireError::InvalidEntity),
        // Member values of the wrong JSON type.
        (
            node_with(r#""id":"1","labels":"Person","props":{}"#),
            WireError::InvalidEntity,
        ),
        (
            node_with(r#""id":"1","labels":["A",1],"props":{}"#),
            WireError::InvalidEntity,
        ),
        (
            node_with(r#""id":"1","labels":[],"props":[]"#),
            WireError::InvalidEntity,
        ),
        (
            edge_with(r#""id":"1","type":7,"src":"1","dst":"2","props":{}"#),
            WireError::InvalidEntity,
        ),
        (
            path_with(r#""nodes":"1","edges":[]"#),
            WireError::InvalidEntity,
        ),
        // The payload or the envelope itself is malformed.
        (
            r#"{"$grax":"node","v":[]}"#.to_owned(),
            WireError::InvalidEnvelope,
        ),
        (
            r#"{"$grax":"path","v":"42"}"#.to_owned(),
            WireError::InvalidEnvelope,
        ),
        (
            format!(r#"{{"$grax":"path","v":{{{db},"nodes":["1"],"edges":[]}},"x":0}}"#),
            WireError::InvalidEnvelope,
        ),
    ];
    for (json, expected) in cases {
        assert_eq!(
            from_json::<WireCell>(&json).unwrap_err(),
            expected,
            "{json}"
        );
    }
}

#[test]
fn path_count_rule_is_enforced_on_decode_and_encode() {
    let quoted = |ids: &[u64]| {
        ids.iter()
            .map(|id| format!(r#""{id}""#))
            .collect::<Vec<_>>()
            .join(",")
    };
    let bad_counts: [(&[u64], &[u64]); 3] = [(&[1], &[1]), (&[], &[]), (&[1, 2, 3], &[1])];
    for (nodes, edges) in bad_counts {
        let json = format!(
            r#"{{"$grax":"path","v":{{"db":"00000000000000000000000000001234","nodes":[{}],"edges":[{}]}}}}"#,
            quoted(nodes),
            quoted(edges)
        );
        let in_list = format!("[1,{json}]");
        assert_rejects(&[
            (json.as_str(), WireError::InvalidEntity),
            (in_list.as_str(), WireError::InvalidEntity),
        ]);
        let bad = path(nodes, edges);
        for cell in [
            bad.clone(),
            WireCell::List(vec![WireCell::Null, bad.clone()]),
            node(1, &[], &[("route", bad)]),
        ] {
            assert_eq!(
                to_json(&cell).unwrap_err(),
                WireError::InvalidEntity,
                "{cell:?}"
            );
        }
    }
    assert_round_trips(&[(
        r#"{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["1"],"edges":[]}}"#,
        path(&[1], &[]),
    )]);
}

#[test]
fn entity_props_keys_are_literal() {
    assert_round_trips(&[(
        r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"1","labels":[],"props":{"$grax-k":1,"plain":{"$grax":"int","v":"9007199254740992"}}}}"#,
        node(
            1,
            &[],
            &[
                ("$grax-k", WireCell::Int(1)),
                ("plain", WireCell::Int(9_007_199_254_740_992)),
            ],
        ),
    )]);
}

#[test]
fn spec_non_entity_examples_round_trip_byte_exact() {
    assert_round_trips(&[
        (
            r#"{"$grax":"int","v":"9007199254740992"}"#,
            WireCell::Int(9_007_199_254_740_992),
        ),
        (r#""9007199254740992""#, str_cell("9007199254740992")),
        (r#"{"$grax":"f64","v":"-0"}"#, WireCell::Float(-0.0)),
        (r#"{"$grax":"f64","v":"nan"}"#, WireCell::Float(f64::NAN)),
        (
            r#"{"$grax":"bytes","v":"AAEC/w=="}"#,
            WireCell::Bytes(vec![0x00, 0x01, 0x02, 0xff]),
        ),
        (
            r#"{"$grax":"map","v":{"$grax-user":"literal","plain":1}}"#,
            map(&[
                ("$grax-user", str_cell("literal")),
                ("plain", WireCell::Int(1)),
            ]),
        ),
    ]);
    assert_ne!(
        from_json::<WireCell>(r#"{"$grax":"int","v":"9007199254740992"}"#).unwrap(),
        from_json::<WireCell>(r#""9007199254740992""#).unwrap()
    );
}

#[test]
fn phase5_gate_non_entity_rows_round_trip() {
    // grax-server/tests/phase5_gate.rs:889-941, the non-entity rows.
    assert_round_trips(&[
        (
            r#"{"$grax":"int","v":"9007199254740992"}"#,
            WireCell::Int(9_007_199_254_740_992),
        ),
        (r#""9007199254740992""#, str_cell("9007199254740992")),
        ("0.0", WireCell::Float(0.0)),
        (r#"{"$grax":"f64","v":"-0"}"#, WireCell::Float(-0.0)),
        (r#"{"$grax":"f64","v":"nan"}"#, WireCell::Float(f64::NAN)),
        (
            r#"{"$grax":"f64","v":"inf"}"#,
            WireCell::Float(f64::INFINITY),
        ),
        (
            r#"{"$grax":"f64","v":"-inf"}"#,
            WireCell::Float(f64::NEG_INFINITY),
        ),
        (
            r#"{"$grax":"bytes","v":"3q2+7w=="}"#,
            WireCell::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
        ),
        (
            r#"{"$grax":"map","v":{"$grax-user":"literal"}}"#,
            map(&[("$grax-user", str_cell("literal"))]),
        ),
    ]);
    let positive = from_json::<WireCell>("0.0").unwrap();
    let negative = from_json::<WireCell>(r#"{"$grax":"f64","v":"-0"}"#).unwrap();
    assert_ne!(positive, negative);
}

#[test]
fn phase5_gate_rejections_are_typed() {
    // grax-server/tests/phase5_gate.rs:943-979.
    assert_rejects(&[
        (r#"{"$grax":"mystery","v":1}"#, WireError::UnknownTag),
        (
            r#"{"$grax":"int","v":"9007199254740992","x":0}"#,
            WireError::InvalidEnvelope,
        ),
        (r#"{"$grax":"int"}"#, WireError::InvalidEnvelope),
        (
            r#"{"$grax":"int","$grax":"int","v":"9007199254740992"}"#,
            WireError::DuplicateKey,
        ),
        (
            r#"{"$grax":"bytes","v":"AQI"}"#,
            WireError::NonCanonicalBase64,
        ),
        (
            r#"{"$grax":"int","v":"09007199254740992"}"#,
            WireError::InvalidTaggedInt,
        ),
        (r#"{"$grax":"int","v":"7"}"#, WireError::InvalidTaggedInt),
        (r#"{"$grax-user":1}"#, WireError::MapEscapeRequired),
    ]);
}

#[test]
fn duplicate_keys_are_rejected_at_every_site() {
    assert_rejects(&[
        (
            r#"{"$grax":"int","v":"9007199254740992","v":"9007199254740993"}"#,
            WireError::DuplicateKey,
        ),
        (r#"{"a":1,"a":2}"#, WireError::DuplicateKey),
        (
            r#"{"$grax":"map","v":{"$grax-k":1,"$grax-k":2}}"#,
            WireError::DuplicateKey,
        ),
        (r#"[0,{"a":{"b":1,"b":1}}]"#, WireError::DuplicateKey),
    ]);
}

#[test]
fn envelope_member_and_tag_faults() {
    assert_rejects(&[
        (r#"{"$grax":"f64"}"#, WireError::InvalidEnvelope),
        (r#"{"$grax":"f64","w":"nan"}"#, WireError::InvalidEnvelope),
        (
            r#"{"v":"nan","$grax":"f64","w":2}"#,
            WireError::InvalidEnvelope,
        ),
        (r#"{"$grax":1,"v":"x"}"#, WireError::InvalidEnvelope),
        (r#"{"$grax":null,"v":"x"}"#, WireError::InvalidEnvelope),
        (r#"{"$grax":["int"],"v":"x"}"#, WireError::InvalidEnvelope),
        (
            r#"{"$grax":"INT","v":"9007199254740992"}"#,
            WireError::UnknownTag,
        ),
        (r#"{"$grax":"","v":1}"#, WireError::UnknownTag),
        (
            r#"{"$grax":"mystery","v":{"a":1,"a":2}}"#,
            WireError::UnknownTag,
        ),
        (r#"{"$grax":"mystery","v":1e400}"#, WireError::UnknownTag),
    ]);
}

#[test]
fn tagged_payload_faults() {
    let mut cases = Vec::new();
    for bad in [
        "7",
        "-9007199254740991",
        "0",
        "-0",
        "+9007199254740992",
        "09007199254740992",
        "9223372036854775808",
        "",
        "1e16",
        " 9007199254740992",
    ] {
        cases.push((
            format!(r#"{{"$grax":"int","v":"{bad}"}}"#),
            WireError::InvalidTaggedInt,
        ));
    }
    for bad in ["NaN", "Infinity", "+inf", "0", "-0.0", "1.5", ""] {
        cases.push((
            format!(r#"{{"$grax":"f64","v":"{bad}"}}"#),
            WireError::InvalidEnvelope,
        ));
    }
    for bad in ["AQI", "AQJ=", "AQI==", "-_8=", "AQI=\\n"] {
        cases.push((
            format!(r#"{{"$grax":"bytes","v":"{bad}"}}"#),
            WireError::NonCanonicalBase64,
        ));
    }
    for (tag, payload) in [
        ("int", "9007199254740992"),
        ("f64", "0"),
        ("bytes", "[1]"),
        ("map", "[1]"),
        ("map", r#"{"plain":1}"#),
        ("map", "{}"),
    ] {
        cases.push((
            format!(r#"{{"$grax":"{tag}","v":{payload}}}"#),
            WireError::InvalidEnvelope,
        ));
    }
    let cases: Vec<(&str, WireError)> = cases
        .iter()
        .map(|(json, error)| (json.as_str(), error.clone()))
        .collect();
    assert_rejects(&cases);
}

#[test]
fn unescaped_reserved_keys_are_rejected() {
    assert_rejects(&[
        (r#"{"$grax-user":1}"#, WireError::MapEscapeRequired),
        (r#"{"plain":1,"$graxy":2}"#, WireError::MapEscapeRequired),
        (r#"[{"$grax-k":1}]"#, WireError::MapEscapeRequired),
        (
            r#"{"$grax":"map","v":{"$grax-k":{"$grax-j":1}}}"#,
            WireError::MapEscapeRequired,
        ),
    ]);
}

#[test]
fn bare_non_canonical_numbers_are_rejected() {
    assert_rejects(&[
        ("9007199254740992", WireError::InvalidTaggedInt),
        ("-9007199254740992", WireError::InvalidTaggedInt),
        ("18446744073709551615", WireError::InvalidTaggedInt),
        ("18446744073709551616", WireError::InvalidTaggedInt),
        ("-9223372036854775809", WireError::InvalidTaggedInt),
        ("-0", WireError::InvalidEnvelope),
        ("-0.0", WireError::InvalidEnvelope),
        ("-1e-400", WireError::InvalidEnvelope),
    ]);
}

#[test]
fn accepted_edge_cases() {
    assert_round_trips(&[
        ("9007199254740991", WireCell::Int(9_007_199_254_740_991)),
        ("-9007199254740991", WireCell::Int(-9_007_199_254_740_991)),
        (
            r#"{"$grax":"int","v":"-9223372036854775808"}"#,
            WireCell::Int(i64::MIN),
        ),
        (
            r#"{"$grax":"int","v":"9223372036854775807"}"#,
            WireCell::Int(i64::MAX),
        ),
        (r#""$grax""#, str_cell("$grax")),
        (
            r#"{"$grax":"map","v":{"$grax":1}}"#,
            map(&[("$grax", WireCell::Int(1))]),
        ),
        (
            r#"[null,true,{"a$grax":[]}]"#,
            WireCell::List(vec![
                WireCell::Null,
                WireCell::Bool(true),
                map(&[("a$grax", WireCell::List(Vec::new()))]),
            ]),
        ),
    ]);
}

#[test]
fn syntax_failures_surface_as_codec_errors() {
    let oversized = "x".repeat(3 << 20);
    for json in ["", "xxx", "[1,]", "1 2", r#"{"a":}"#, oversized.as_str()] {
        assert!(
            matches!(from_json::<WireCell>(json), Err(WireError::Codec(_))),
            "{}",
            &json[..json.len().min(16)]
        );
    }
}

#[derive(Debug, Deserialize)]
struct Holder {
    cell: WireCell,
    cells: Vec<WireCell>,
}

#[test]
fn wire_cell_inside_containers_uses_the_owned_span_entry() {
    let json = r#"{"cell":{"$grax":"bytes","v":"AQ=="},"cells":[1,{"$grax":"f64","v":"inf"}]}"#;
    let expected_cells = vec![WireCell::Int(1), WireCell::Float(f64::INFINITY)];

    let borrowed: Holder = from_json(json).unwrap();
    assert_eq!(borrowed.cell, WireCell::Bytes(vec![1]));
    assert_eq!(borrowed.cells, expected_cells);

    let streamed: Holder = serde_json::from_reader(json.as_bytes()).unwrap();
    assert_eq!(streamed.cell, WireCell::Bytes(vec![1]));
    assert_eq!(streamed.cells, expected_cells);

    assert_eq!(
        from_json::<Holder>(r#"{"cell":{"a":1,"a":2},"cells":[]}"#).unwrap_err(),
        WireError::DuplicateKey
    );
    assert_eq!(
        from_json::<Holder>(r#"{"cell":0,"cells":[{"$grax":"mystery","v":1}]}"#).unwrap_err(),
        WireError::UnknownTag
    );
    assert_eq!(
        from_json::<Vec<WireCell>>(r#"[{"$grax":"f64","v":"-0"},"x"]"#).unwrap(),
        vec![WireCell::Float(-0.0), str_cell("x")]
    );
}

#[test]
fn depth_64_map_escapes_lists_and_node_props_decode() {
    let (json, cell) = nested_map_escapes(64);
    assert!(
        serde_json::from_str::<serde_json::Value>(&json).is_err(),
        "64 map escapes must exceed serde_json's own recursion limit"
    );
    assert_round_trips(&[(json.as_str(), cell.clone())]);

    let holder: Holder = from_json(&format!(r#"{{"cell":{json},"cells":[{json}]}}"#)).unwrap();
    assert_eq!(holder.cell, cell);
    assert_eq!(holder.cells, vec![cell]);

    let mut list = WireCell::Int(0);
    for _ in 0..64 {
        list = WireCell::List(vec![list]);
    }
    let lists = format!("{}0{}", "[".repeat(64), "]".repeat(64));
    assert_round_trips(&[(lists.as_str(), list)]);

    let (json, cell) = nested_nodes(64);
    assert!(
        serde_json::from_str::<serde_json::Value>(&json).is_err(),
        "64 nested node props must exceed serde_json's own recursion limit"
    );
    assert_round_trips(&[(json.as_str(), cell)]);
}

struct FailingValue;

impl Serialize for FailingValue {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("refused"))
    }
}

#[test]
fn to_json_maps_serializer_failures_to_codec() {
    assert_eq!(
        to_json(&FailingValue).unwrap_err(),
        WireError::Codec("refused".to_owned())
    );
}

/// Finite floats with short decimals, which serde_json's default parser reproduces exactly, plus
/// the four exceptional values.
fn float_strategy() -> impl Strategy<Value = f64> {
    prop_oneof![
        (-(1i32 << 20)..(1 << 20), 0u32..10).prop_map(|(m, k)| f64::from(m) / f64::from(1u32 << k)),
        Just(f64::NAN),
        Just(f64::INFINITY),
        Just(f64::NEG_INFINITY),
        Just(-0.0),
    ]
}

fn entity_strategy(
    props: impl Strategy<Value = BTreeMap<String, WireCell>> + Clone,
) -> impl Strategy<Value = WireCell> {
    prop_oneof![
        (
            any::<u128>(),
            any::<u64>(),
            proptest::collection::vec("[A-Za-z]{0,4}", 0..3),
            props.clone(),
        )
            .prop_map(|(db, id, labels, props)| WireCell::Node(WireNode {
                db: DatabaseId(db),
                id: NodeId(id),
                labels,
                props,
            })),
        (
            any::<u128>(),
            (any::<u64>(), any::<u64>(), any::<u64>()),
            "[A-Z]{0,4}",
            props,
        )
            .prop_map(|(db, (id, src, dst), ty, props)| WireCell::Edge(WireEdge {
                db: DatabaseId(db),
                id: EdgeId(id),
                ty,
                src: NodeId(src),
                dst: NodeId(dst),
                props,
            })),
        (
            any::<u128>(),
            proptest::collection::vec(any::<u64>(), 1..5),
            any::<u64>(),
        )
            .prop_map(|(db, nodes, edge_seed)| {
                let edges = (1..nodes.len() as u64)
                    .map(|i| EdgeId(edge_seed.wrapping_add(i)))
                    .collect();
                WireCell::Path(WirePath {
                    db: DatabaseId(db),
                    nodes: nodes.into_iter().map(NodeId).collect(),
                    edges,
                })
            }),
    ]
}

const KEYS: &str = "[a-z]{0,4}|\\$grax[a-z-]{0,4}";

fn cell_strategy() -> impl Strategy<Value = WireCell> {
    let leaf = prop_oneof![
        Just(WireCell::Null),
        any::<bool>().prop_map(WireCell::Bool),
        any::<i64>().prop_map(WireCell::Int),
        float_strategy().prop_map(WireCell::Float),
        any::<String>().prop_map(WireCell::Str),
        proptest::collection::vec(any::<u8>(), 0..16).prop_map(WireCell::Bytes),
        entity_strategy(Just(BTreeMap::new())),
    ];
    leaf.prop_recursive(4, 48, 6, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..6).prop_map(WireCell::List),
            proptest::collection::btree_map(KEYS, inner.clone(), 0..6).prop_map(WireCell::Map),
            entity_strategy(proptest::collection::btree_map(KEYS, inner, 0..4)),
        ]
    })
}

proptest! {
    #[test]
    fn cells_round_trip(cell in cell_strategy()) {
        let json = to_json(&cell).unwrap();
        let decoded = from_json::<WireCell>(&json).unwrap();
        prop_assert_eq!(&decoded, &cell);
        prop_assert_eq!(to_json(&decoded).unwrap(), json);
    }
}
