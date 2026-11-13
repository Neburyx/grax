//! External integration coverage for `wire_cell_table_text` (Phase 6 Slice 5, sub-slice 5b, Story
//! 1): the storage-free `WireCell -> compact table text` conversion a remote read will need, proven
//! in isolation before any production HTTP call exists to feed it. One test per `WireCell` variant.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use grax::Value;
use grax_cli::{render_value, wire_cell_table_text};
use grax_core::{DatabaseId, EdgeId, NodeId};
use grax_wire::{to_json, WireCell, WireEdge, WireNode, WirePath};

fn db_id() -> DatabaseId {
    DatabaseId(0x1111_1111_1111_1111_1111_1111_1111_1111)
}

#[test]
fn null_matches_render_value() {
    assert_eq!(
        wire_cell_table_text(&WireCell::Null).unwrap(),
        render_value(&Value::Null)
    );
}

#[test]
fn bool_matches_render_value() {
    assert_eq!(
        wire_cell_table_text(&WireCell::Bool(true)).unwrap(),
        render_value(&Value::Bool(true))
    );
    assert_eq!(
        wire_cell_table_text(&WireCell::Bool(false)).unwrap(),
        render_value(&Value::Bool(false))
    );
}

#[test]
fn int_matches_render_value() {
    for i in [0_i64, -1, i64::MIN, i64::MAX] {
        assert_eq!(
            wire_cell_table_text(&WireCell::Int(i)).unwrap(),
            render_value(&Value::Int(i))
        );
    }
}

#[test]
fn float_matches_render_value_including_special_cases() {
    for f in [
        0.0_f64,
        -0.0,
        1.5,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        assert_eq!(
            wire_cell_table_text(&WireCell::Float(f)).unwrap(),
            render_value(&Value::Float(f))
        );
    }
}

#[test]
fn str_matches_render_value_including_escapes() {
    for s in ["plain", "has \"quotes\"", "line\nbreak", "tab\ttab"] {
        assert_eq!(
            wire_cell_table_text(&WireCell::Str(s.to_string())).unwrap(),
            render_value(&Value::Str(s.to_string()))
        );
    }
}

#[test]
fn bytes_matches_render_value() {
    let bytes = vec![0x00, 0xff, 0x10, 0xab];
    assert_eq!(
        wire_cell_table_text(&WireCell::Bytes(bytes.clone())).unwrap(),
        render_value(&Value::Bytes(bytes))
    );
}

#[test]
fn list_recurses_and_joins_with_comma_space() {
    let cell = WireCell::List(vec![WireCell::Int(1), WireCell::Str("two".to_string())]);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "[1, \"two\"]");
}

#[test]
fn empty_list_renders_empty_brackets() {
    assert_eq!(wire_cell_table_text(&WireCell::List(vec![])).unwrap(), "[]");
}

#[test]
fn map_renders_quoted_keys_and_recurses_values() {
    let mut map = BTreeMap::new();
    map.insert("a".to_string(), WireCell::Int(1));
    map.insert("b".to_string(), WireCell::Bool(true));
    let cell = WireCell::Map(map);
    assert_eq!(
        wire_cell_table_text(&cell).unwrap(),
        "{\"a\": 1, \"b\": true}"
    );
}

#[test]
fn node_renders_labels_and_properties_like_render_node() {
    let mut props = BTreeMap::new();
    props.insert("name".to_string(), WireCell::Str("Ada".to_string()));
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec!["Person".to_string()],
        props,
    };
    let cell = WireCell::Node(node);
    assert_eq!(
        wire_cell_table_text(&cell).unwrap(),
        "(:Person {name:\"Ada\"})"
    );
}

#[test]
fn node_with_multiple_labels_and_no_properties_omits_braces() {
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec!["Person".to_string(), "Employee".to_string()],
        props: BTreeMap::new(),
    };
    let cell = WireCell::Node(node);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "(:Person:Employee)");
}

#[test]
fn node_with_no_labels_and_properties_omits_leading_space() {
    let mut props = BTreeMap::new();
    props.insert("x".to_string(), WireCell::Int(1));
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec![],
        props,
    };
    let cell = WireCell::Node(node);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "({x:1})");
}

#[test]
fn node_with_no_labels_and_no_properties_renders_empty_parens() {
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec![],
        props: BTreeMap::new(),
    };
    let cell = WireCell::Node(node);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "()");
}

#[test]
fn edge_renders_type_and_properties_like_render_edge() {
    let mut props = BTreeMap::new();
    props.insert("since".to_string(), WireCell::Int(2020));
    let edge = WireEdge {
        db: db_id(),
        id: EdgeId(7u64),
        ty: "KNOWS".to_string(),
        src: NodeId(1u64),
        dst: NodeId(2u64),
        props,
    };
    let cell = WireCell::Edge(edge);
    assert_eq!(
        wire_cell_table_text(&cell).unwrap(),
        "[:KNOWS {since:2020}]"
    );
}

#[test]
fn edge_with_no_properties_omits_braces() {
    let edge = WireEdge {
        db: db_id(),
        id: EdgeId(7u64),
        ty: "KNOWS".to_string(),
        src: NodeId(1u64),
        dst: NodeId(2u64),
        props: BTreeMap::new(),
    };
    let cell = WireCell::Edge(edge);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "[:KNOWS]");
}

#[test]
fn path_renders_as_its_own_canonical_tagged_cell_json() {
    let path = WirePath {
        db: db_id(),
        nodes: vec![NodeId(1u64), NodeId(2u64)],
        edges: vec![EdgeId(7u64)],
    };
    let cell = WireCell::Path(path);
    let expected = to_json(&cell).unwrap();
    assert_eq!(wire_cell_table_text(&cell).unwrap(), expected);
    assert!(expected.contains("\"$grax\":\"path\""));
}

#[test]
fn nested_entity_inside_list_recurses_through_the_same_conversion() {
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec!["Person".to_string()],
        props: BTreeMap::new(),
    };
    let cell = WireCell::List(vec![WireCell::Node(node)]);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "[(:Person)]");
}

#[test]
fn nested_entity_inside_map_value_recurses_through_the_same_conversion() {
    let edge = WireEdge {
        db: db_id(),
        id: EdgeId(7u64),
        ty: "KNOWS".to_string(),
        src: NodeId(1u64),
        dst: NodeId(2u64),
        props: BTreeMap::new(),
    };
    let mut map = BTreeMap::new();
    map.insert("rel".to_string(), WireCell::Edge(edge));
    let cell = WireCell::Map(map);
    assert_eq!(wire_cell_table_text(&cell).unwrap(), "{\"rel\": [:KNOWS]}");
}

#[test]
fn node_property_value_that_is_itself_a_path_renders_via_the_same_conversion() {
    let path = WirePath {
        db: db_id(),
        nodes: vec![NodeId(1u64)],
        edges: vec![],
    };
    let mut props = BTreeMap::new();
    props.insert("route".to_string(), WireCell::Path(path.clone()));
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec![],
        props,
    };
    let cell = WireCell::Node(node);
    let expected_path_json = to_json(&WireCell::Path(path)).unwrap();
    assert_eq!(
        wire_cell_table_text(&cell).unwrap(),
        format!("({{route:{expected_path_json}}})")
    );
}
