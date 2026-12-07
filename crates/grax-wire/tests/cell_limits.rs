//! Criterion 3a: cell depth and size limits, both directions, and `WireCell::validate`
//! (spec :37-40, :71-74).

use std::collections::BTreeMap;

use grax_core::{DatabaseId, EdgeId, ErrorCode, NodeId};
use grax_wire::{
    from_json, to_json, WireCell, WireEdge, WireError, WireNode, WirePath, MAX_NESTING_DEPTH,
    MAX_VALUE_BYTES,
};
use serde::Deserialize;

const DB_JSON: &str = r#""db":"00000000000000000000000000001234""#;

fn node_with(props: BTreeMap<String, WireCell>) -> WireCell {
    WireCell::Node(WireNode {
        db: DatabaseId(0x1234),
        id: NodeId(1),
        labels: vec![],
        props,
    })
}

fn path(nodes: &[u64], edges: &[u64]) -> WireCell {
    WireCell::Path(WirePath {
        db: DatabaseId(0x1234),
        nodes: nodes.iter().copied().map(NodeId).collect(),
        edges: edges.iter().copied().map(EdgeId).collect(),
    })
}

fn one(key: &str, value: WireCell) -> BTreeMap<String, WireCell> {
    BTreeMap::from([(key.to_owned(), value)])
}

/// Wraps an encoded cell and its value in one more level of a shape.
type Level = fn(String, WireCell) -> (String, WireCell);

/// `depth` levels of one shape around `leaf`, which therefore sits at depth `depth`.
fn nest(depth: usize, leaf: (&str, WireCell), wrap: Level) -> (String, WireCell) {
    let (mut json, mut cell) = (leaf.0.to_owned(), leaf.1);
    for _ in 0..depth {
        (json, cell) = wrap(json, cell);
    }
    (json, cell)
}

fn list_level(json: String, cell: WireCell) -> (String, WireCell) {
    (format!("[{json}]"), WireCell::List(vec![cell]))
}

fn map_escape_level(json: String, cell: WireCell) -> (String, WireCell) {
    (
        format!(r#"{{"$grax":"map","v":{{"$grax-k":{json}}}}}"#),
        WireCell::Map(one("$grax-k", cell)),
    )
}

fn node_level(json: String, cell: WireCell) -> (String, WireCell) {
    (
        format!(
            r#"{{"$grax":"node","v":{{{DB_JSON},"id":"1","labels":[],"props":{{"p":{json}}}}}}}"#
        ),
        node_with(one("p", cell)),
    )
}

const SHAPES: [(&str, Level); 3] = [
    ("lists", list_level),
    ("map escapes", map_escape_level),
    ("node props", node_level),
];

fn zero() -> (&'static str, WireCell) {
    ("0", WireCell::Int(0))
}

#[test]
fn depth_64_is_accepted_and_65_rejected_on_decode() {
    for (shape, wrap) in SHAPES {
        let (json, cell) = nest(MAX_NESTING_DEPTH, zero(), wrap);
        assert_eq!(from_json::<WireCell>(&json).unwrap(), cell, "{shape}");

        let (too_deep, _) = nest(MAX_NESTING_DEPTH + 1, zero(), wrap);
        assert_eq!(
            from_json::<WireCell>(&too_deep).unwrap_err(),
            WireError::NestingTooDeep,
            "{shape}"
        );
        if shape != "lists" {
            assert!(
                serde_json::from_str::<serde_json::Value>(&too_deep).is_err(),
                "{shape}: the 65-deep shape exceeds serde_json's 128 levels"
            );
        }
    }
    // grax-server/tests/phase5_gate.rs:982-990.
    let too_deep = format!(
        "{}0{}",
        "[".repeat(MAX_NESTING_DEPTH + 1),
        "]".repeat(MAX_NESTING_DEPTH + 1)
    );
    assert_eq!(
        from_json::<WireCell>(&too_deep).unwrap_err(),
        WireError::NestingTooDeep
    );
}

#[test]
fn depth_64_is_accepted_and_65_rejected_on_encode() {
    for (shape, wrap) in SHAPES {
        let (json, cell) = nest(MAX_NESTING_DEPTH, zero(), wrap);
        assert_eq!(to_json(&cell).unwrap(), json, "{shape}");

        let (_, too_deep) = nest(MAX_NESTING_DEPTH + 1, zero(), wrap);
        assert_eq!(
            to_json(&too_deep).unwrap_err(),
            WireError::NestingTooDeep,
            "{shape}"
        );
    }
    // grax-server/tests/phase5_gate.rs:991-998.
    let mut too_deep_cell = WireCell::Int(0);
    for _ in 0..=MAX_NESTING_DEPTH {
        too_deep_cell = WireCell::List(vec![too_deep_cell]);
    }
    assert_eq!(
        to_json(&too_deep_cell).unwrap_err(),
        WireError::NestingTooDeep
    );
}

#[test]
fn empty_container_at_depth_64_is_accepted() {
    let empty_node = (
        r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"1","labels":[],"props":{}}}"#,
        node_with(BTreeMap::new()),
    );
    let short_path = (
        r#"{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["1"],"edges":[]}}"#,
        path(&[1], &[]),
    );
    for leaf in [
        ("[]", WireCell::List(vec![])),
        ("{}", WireCell::Map(BTreeMap::new())),
        empty_node,
        short_path,
    ] {
        let (json, cell) = nest(MAX_NESTING_DEPTH, leaf, list_level);
        assert_eq!(from_json::<WireCell>(&json).unwrap(), cell, "{json}");
        assert_eq!(to_json(&cell).unwrap(), json);
        assert_eq!(cell.validate(), Ok(()));
    }
}

#[test]
fn depth_check_precedes_descent() {
    // The child at depth 65 is never parsed: its duplicate key would otherwise win.
    let (json, _) = nest(
        MAX_NESTING_DEPTH + 1,
        (r#"{"a":1,"a":2}"#, WireCell::Null),
        list_level,
    );
    assert_eq!(
        from_json::<WireCell>(&json).unwrap_err(),
        WireError::NestingTooDeep
    );
    // The path at depth 65 is never checked: its bad count would otherwise win.
    let (_, cell) = nest(MAX_NESTING_DEPTH + 1, ("", path(&[1], &[1])), list_level);
    assert_eq!(cell.validate(), Err(WireError::NestingTooDeep));
    assert_eq!(to_json(&cell).unwrap_err(), WireError::NestingTooDeep);

    // Far deeper than any stack-sized recursion would survive, if it descended unchecked.
    let deep = 10_000;
    let json = format!("{}{}", "[".repeat(deep), "]".repeat(deep));
    assert_eq!(
        from_json::<WireCell>(&json).unwrap_err(),
        WireError::NestingTooDeep
    );
    let mut cell = WireCell::Null;
    for _ in 0..deep {
        cell = WireCell::List(vec![cell]);
    }
    assert_eq!(to_json(&cell).unwrap_err(), WireError::NestingTooDeep);
    // Unwind iteratively so the drop does not recurse 10 000 frames.
    while let WireCell::List(mut items) = cell {
        cell = items.pop().unwrap_or(WireCell::Null);
    }
}

#[derive(Debug, Deserialize)]
struct Holder {
    cell: WireCell,
}

/// A JSON string literal whose span is exactly `len` bytes.
fn string_span(len: usize) -> String {
    format!("\"{}\"", "x".repeat(len - 2))
}

#[test]
fn oversized_values_are_rejected_on_decode() {
    // grax-server/tests/phase5_gate.rs:1000-1004.
    let oversized = format!("\"{}\"", "x".repeat(MAX_VALUE_BYTES + 1));
    assert_eq!(
        from_json::<WireCell>(&oversized).unwrap_err(),
        WireError::ValueTooLarge
    );

    let at_limit = string_span(MAX_VALUE_BYTES);
    assert_eq!(
        from_json::<WireCell>(&at_limit).unwrap(),
        WireCell::Str("x".repeat(MAX_VALUE_BYTES - 2))
    );
    let over_limit = string_span(MAX_VALUE_BYTES + 1);
    let array = format!("[{}0]", "0,".repeat(MAX_VALUE_BYTES / 2));
    let map = format!(r#"{{"k":"{}"}}"#, "x".repeat(MAX_VALUE_BYTES));
    let bytes = format!(
        r#"{{"$grax":"bytes","v":"{}"}}"#,
        "A".repeat(MAX_VALUE_BYTES)
    );
    for json in [&over_limit, &array, &map, &bytes] {
        assert_eq!(
            from_json::<WireCell>(json).unwrap_err(),
            WireError::ValueTooLarge,
            "{}",
            &json[..16]
        );
    }
    // Each cell inside a container gets its own preflight.
    let holder: Holder = from_json(&format!(r#"{{"cell":{at_limit}}}"#)).unwrap();
    assert_eq!(holder.cell, WireCell::Str("x".repeat(MAX_VALUE_BYTES - 2)));
    assert_eq!(
        from_json::<Holder>(&format!(r#"{{"cell":{over_limit}}}"#)).unwrap_err(),
        WireError::ValueTooLarge
    );
}

#[test]
fn oversized_values_are_rejected_on_encode() {
    // grax-server/tests/phase5_gate.rs:1005-1008.
    assert_eq!(
        to_json(&WireCell::Str("x".repeat(MAX_VALUE_BYTES + 1))).unwrap_err(),
        WireError::ValueTooLarge
    );

    let at_limit = WireCell::Str("x".repeat(MAX_VALUE_BYTES - 2));
    assert_eq!(to_json(&at_limit).unwrap().len(), MAX_VALUE_BYTES);
    let big = || WireCell::Str("x".repeat(MAX_VALUE_BYTES / 2));
    for cell in [
        WireCell::Str("x".repeat(MAX_VALUE_BYTES - 1)),
        WireCell::List(vec![WireCell::Int(0); MAX_VALUE_BYTES / 2 + 1]),
        WireCell::Map(BTreeMap::from([
            ("a".to_owned(), big()),
            ("b".to_owned(), big()),
        ])),
        WireCell::Bytes(vec![0; MAX_VALUE_BYTES / 4 * 3]),
        node_with(BTreeMap::from([
            ("a".to_owned(), big()),
            ("b".to_owned(), big()),
        ])),
        WireCell::Edge(WireEdge {
            db: DatabaseId(1),
            id: EdgeId(1),
            ty: "x".repeat(MAX_VALUE_BYTES),
            src: NodeId(1),
            dst: NodeId(2),
            props: BTreeMap::new(),
        }),
    ] {
        assert_eq!(to_json(&cell).unwrap_err(), WireError::ValueTooLarge);
    }

    // The budget is per top-level cell, not per document.
    let cells = vec![big(), big(), big()];
    assert!(to_json(&cells).unwrap().len() > MAX_VALUE_BYTES);
}

#[test]
fn validate_enforces_depth_and_path_counts() {
    let bad_path = path(&[1], &[1]);
    assert_eq!(path(&[1, 2], &[7]).validate(), Ok(()));
    assert_eq!(bad_path.validate(), Err(WireError::InvalidEntity));
    assert_eq!(
        WireCell::List(vec![WireCell::Null, bad_path.clone()]).validate(),
        Err(WireError::InvalidEntity)
    );
    let edge = WireCell::Edge(WireEdge {
        db: DatabaseId(1),
        id: EdgeId(1),
        ty: "T".to_owned(),
        src: NodeId(1),
        dst: NodeId(2),
        props: one("route", bad_path),
    });
    assert_eq!(edge.validate(), Err(WireError::InvalidEntity));

    for (shape, wrap) in SHAPES {
        let (_, ok) = nest(MAX_NESTING_DEPTH, zero(), wrap);
        assert_eq!(ok.validate(), Ok(()), "{shape}");
        let (_, too_deep) = nest(MAX_NESTING_DEPTH + 1, zero(), wrap);
        assert_eq!(
            too_deep.validate(),
            Err(WireError::NestingTooDeep),
            "{shape}"
        );
    }
    // Size is the codec's limit, not `validate`'s (spec :782-784).
    assert_eq!(
        WireCell::Str("x".repeat(MAX_VALUE_BYTES + 1)).validate(),
        Ok(())
    );
}

#[test]
fn limit_errors_stay_distinct() {
    let limits = [
        WireError::NestingTooDeep,
        WireError::ValueTooLarge,
        WireError::ResponseBufferOverflow,
    ];
    for (i, a) in limits.iter().enumerate() {
        for b in &limits[i + 1..] {
            assert_ne!(a, b);
            assert_ne!(a.to_string(), b.to_string());
        }
    }
    assert_eq!(WireError::NestingTooDeep.code(), ErrorCode::InvalidArgument);
    assert_eq!(WireError::ValueTooLarge.code(), ErrorCode::InvalidArgument);
    assert_eq!(
        WireError::ResponseBufferOverflow.code(),
        ErrorCode::ResponseBufferOverflow
    );

    // The codec reports each limit as itself, never as the response cap or a codec failure.
    let (too_deep_json, too_deep_cell) = nest(MAX_NESTING_DEPTH + 1, zero(), list_level);
    let too_large = WireCell::Str("x".repeat(MAX_VALUE_BYTES + 1));
    assert_eq!(
        from_json::<WireCell>(&too_deep_json).unwrap_err(),
        WireError::NestingTooDeep
    );
    assert_eq!(
        to_json(&too_deep_cell).unwrap_err(),
        WireError::NestingTooDeep
    );
    assert_eq!(
        from_json::<WireCell>(&string_span(MAX_VALUE_BYTES + 1)).unwrap_err(),
        WireError::ValueTooLarge
    );
    assert_eq!(to_json(&too_large).unwrap_err(), WireError::ValueTooLarge);
}
