//! Loader + checker for the committed **P0A vectors** (`testkit/vectors/*.json`). Referenced via a
//! pinned path constant so the P0A references survive workspace conversion (phase-0c item 4).

use grax_core::cmp::{self, Trilean};
use grax_core::resultcell::{EdgeSnapshot, NodeSnapshot, PathSnapshot};
use grax_core::{DatabaseId, EdgeId, NodeId, RelTypeId, ResultCell, Value};
use serde_json::Value as J;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Pinned directory of the committed P0A vectors (repo-root `testkit/vectors/`).
pub const VECTORS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testkit/vectors");

fn load(file: &str) -> J {
    let path = PathBuf::from(VECTORS_DIR).join(file);
    let text =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("parse {}: {e}", path.display()))
}

// ---- tagged Value / ResultCell decoding (spec/value-semantics.md §0) -----------------------

fn parse_float(s: &str) -> f64 {
    match s {
        "nan" => f64::NAN,
        "inf" => f64::INFINITY,
        "-inf" => f64::NEG_INFINITY,
        "-0.0" => -0.0,
        _ => s.parse().unwrap_or_else(|_| panic!("bad float token {s}")),
    }
}

/// Decode a tagged `Value`.
pub fn parse_value(j: &J) -> Value {
    match j["t"].as_str().expect("value tag") {
        "null" => Value::Null,
        "bool" => Value::Bool(j["v"].as_bool().unwrap()),
        "int" => Value::Int(j["v"].as_str().unwrap().parse().unwrap()),
        "float" => Value::Float(parse_float(j["v"].as_str().unwrap())),
        "str" => Value::Str(j["v"].as_str().unwrap().to_owned()),
        "bytes" => Value::Bytes(b64decode(j["b64"].as_str().unwrap())),
        "list" => Value::List(j["v"].as_array().unwrap().iter().map(parse_value).collect()),
        "map" => Value::Map(
            j["v"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), parse_value(v)))
                .collect(),
        ),
        other => panic!("bad value tag {other}"),
    }
}

fn lineage(label: &str) -> DatabaseId {
    // "A"/"B"/... -> a distinct u128 lineage (identity only needs distinctness).
    DatabaseId(label.bytes().fold(0u128, |acc, b| acc * 257 + b as u128))
}

/// Decode a tagged `ResultCell` (entity.json encoding).
pub fn parse_resultcell(j: &J) -> ResultCell {
    match j["t"].as_str().expect("resultcell tag") {
        "value" => ResultCell::Value(parse_value(&j["v"])),
        "rlist" => ResultCell::List(
            j["v"]
                .as_array()
                .unwrap()
                .iter()
                .map(parse_resultcell)
                .collect(),
        ),
        "rmap" => ResultCell::Map(
            j["v"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), parse_resultcell(v)))
                .collect(),
        ),
        "node" => ResultCell::Node(NodeSnapshot {
            db: lineage(j["db"].as_str().unwrap()),
            id: NodeId(j["id"].as_str().unwrap().parse().unwrap()),
            labels: vec![],
            props: BTreeMap::new(),
        }),
        "edge" => ResultCell::Edge(EdgeSnapshot {
            db: lineage(j["db"].as_str().unwrap()),
            id: EdgeId(j["id"].as_str().unwrap().parse().unwrap()),
            ty: RelTypeId(0),
            src: NodeId(0),
            dst: NodeId(0),
            props: BTreeMap::new(),
        }),
        "path" => {
            let mut nodes = Vec::new();
            let mut edges = Vec::new();
            for step in j["steps"].as_array().unwrap() {
                if let Some(n) = step.get("n") {
                    nodes.push(NodeId(n.as_str().unwrap().parse().unwrap()));
                } else if let Some(e) = step.get("e") {
                    edges.push(EdgeId(e.as_str().unwrap().parse().unwrap()));
                }
            }
            ResultCell::Path(PathSnapshot {
                db: lineage(j["db"].as_str().unwrap()),
                nodes,
                edges,
            })
        }
        other => panic!("bad resultcell tag {other}"),
    }
}

fn tri(s: &str) -> Trilean {
    match s {
        "true" => Trilean::True,
        "false" => Trilean::False,
        "null" => Trilean::Unknown,
        other => panic!("bad eq expectation {other}"),
    }
}
fn ord(s: &str) -> Ordering {
    match s {
        "lt" => Ordering::Less,
        "eq" => Ordering::Equal,
        "gt" => Ordering::Greater,
        other => panic!("bad cmp expectation {other}"),
    }
}

// ---- Aggregate vectors (spec/aggregate-semantics.md) ---------------------------------------

/// The expected result of one aggregate case: a `ResultCell` value, or an `ArithmeticOverflow`.
pub enum AggExpect {
    Cell(ResultCell),
    Overflow,
}

/// One `aggregate.json` case: the function name (`count_star`/`count`/`collect`/`sum`/`avg`/`min`/
/// `max`), its `ResultCell` inputs, and the expected result. Consumed by `grax-query`'s
/// `aggregate_semantics_matches_spec` (which drives `grax_traverse::aggregate_over`).
pub struct AggCase {
    pub func: String,
    pub inputs: Vec<ResultCell>,
    pub expect: AggExpect,
    pub note: Option<String>,
}

/// Load and decode the `aggregate.json` cases.
pub fn aggregate_cases() -> Vec<AggCase> {
    let j = load("aggregate.json");
    j["cases"]
        .as_array()
        .expect("cases array")
        .iter()
        .map(|c| {
            let func = c["fn"].as_str().expect("fn").to_owned();
            let inputs = c["input"]
                .as_array()
                .expect("input array")
                .iter()
                .map(parse_resultcell)
                .collect();
            let expect = if c["expect"].get("error").is_some() {
                AggExpect::Overflow
            } else {
                AggExpect::Cell(parse_resultcell(&c["expect"]))
            };
            let note = c.get("note").and_then(|n| n.as_str()).map(str::to_owned);
            AggCase {
                func,
                inputs,
                expect,
                note,
            }
        })
        .collect()
}

// ---- Value regime checks -------------------------------------------------------------------

/// Check `eq.json`, `order.json`, `group.json` against the `grax-core` regimes. Panics on mismatch.
pub fn check_value_regimes() {
    check_eq();
    check_order();
    check_group();
}

fn check_eq() {
    let j = load("eq.json");
    for case in j["cases"].as_array().unwrap() {
        let a = parse_value(&case["a"]);
        let b = parse_value(&case["b"]);
        let want = tri(case["eq"].as_str().unwrap());
        assert_eq!(cmp::pred_eq(&a, &b), want, "eq.json case {case}");
    }
}

fn check_order() {
    let j = load("order.json");
    let sorted: Vec<Value> = j["sorted"]
        .as_array()
        .unwrap()
        .iter()
        .map(parse_value)
        .collect();
    // strictly increasing under the total order
    for w in sorted.windows(2) {
        assert_eq!(
            cmp::total_cmp(&w[0], &w[1]),
            Ordering::Less,
            "order.json sorted not strictly increasing at {:?}",
            w
        );
    }
    // sorting a shuffled copy reproduces it
    let mut shuffled = sorted.clone();
    shuffled.reverse();
    shuffled.sort_by(cmp::total_cmp);
    for (i, (x, y)) in sorted.iter().zip(shuffled.iter()).enumerate() {
        assert_eq!(
            cmp::total_cmp(x, y),
            Ordering::Equal,
            "order.json re-sort mismatch at {i}"
        );
    }
    for case in j["pairs"].as_array().unwrap() {
        let a = parse_value(&case["a"]);
        let b = parse_value(&case["b"]);
        assert_eq!(
            cmp::total_cmp(&a, &b),
            ord(case["cmp"].as_str().unwrap()),
            "order.json pair {case}"
        );
    }
}

fn check_group() {
    let j = load("group.json");
    let groups: Vec<Vec<Value>> = j["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g.as_array().unwrap().iter().map(parse_value).collect())
        .collect();
    for (gi, group) in groups.iter().enumerate() {
        // within a group: mutually grouping-equal + shared hash
        for a in group {
            for b in group {
                assert!(cmp::group_eq(a, b), "group {gi}: {a:?} !~ {b:?}");
                assert_eq!(
                    cmp::group_hash_u64(a),
                    cmp::group_hash_u64(b),
                    "group {gi}: hash mismatch"
                );
            }
        }
        // across groups: not grouping-equal
        for (gj, other) in groups.iter().enumerate() {
            if gi == gj {
                continue;
            }
            for a in group {
                for b in other {
                    assert!(
                        !cmp::group_eq(a, b),
                        "groups {gi}/{gj} wrongly equal: {a:?} ~ {b:?}"
                    );
                }
            }
        }
    }
}

// ---- Entity (ResultCell) checks ------------------------------------------------------------

/// Check `entity.json` (eq / order / groups / normalize) against `grax-core`. Panics on mismatch.
pub fn check_entity_semantics() {
    let j = load("entity.json");

    for case in j["eq"].as_array().unwrap() {
        let a = parse_resultcell(&case["a"]);
        let b = parse_resultcell(&case["b"]);
        assert_eq!(
            a.pred_eq(&b),
            tri(case["eq"].as_str().unwrap()),
            "entity.json eq {case}"
        );
    }

    let sorted: Vec<ResultCell> = j["order"]["sorted"]
        .as_array()
        .unwrap()
        .iter()
        .map(parse_resultcell)
        .collect();
    for w in sorted.windows(2) {
        assert_eq!(
            w[0].total_cmp(&w[1]),
            Ordering::Less,
            "entity.json order not strictly increasing"
        );
    }
    for case in j["order"]["pairs"].as_array().unwrap() {
        let a = parse_resultcell(&case["a"]);
        let b = parse_resultcell(&case["b"]);
        assert_eq!(
            a.total_cmp(&b),
            ord(case["cmp"].as_str().unwrap()),
            "entity.json order pair {case}"
        );
    }

    for group in j["groups"].as_array().unwrap() {
        let cells: Vec<ResultCell> = group
            .as_array()
            .unwrap()
            .iter()
            .map(parse_resultcell)
            .collect();
        for a in &cells {
            for b in &cells {
                assert!(a.group_eq(b), "entity.json group: {a:?} !~ {b:?}");
            }
        }
    }

    for case in j["normalize"].as_array().unwrap() {
        let a = parse_resultcell(&case["a"]);
        let b = parse_resultcell(&case["b"]);
        assert_eq!(
            a.pred_eq(&b),
            tri(case["eq"].as_str().unwrap()),
            "entity.json normalize {case}"
        );
        assert!(a.group_eq(&b), "entity.json normalize group {case}");
        assert_eq!(
            a.total_cmp(&b),
            Ordering::Equal,
            "entity.json normalize order {case}"
        );
    }
}

// ---- minimal base64 decoder (standard alphabet, '=' padding) -------------------------------

fn b64val(c: u8) -> i16 {
    match c {
        b'A'..=b'Z' => (c - b'A') as i16,
        b'a'..=b'z' => (c - b'a' + 26) as i16,
        b'0'..=b'9' => (c - b'0' + 52) as i16,
        b'+' => 62,
        b'/' => 63,
        _ => -1,
    }
}

fn b64decode(s: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut acc = 0u32;
    let mut bits = 0u32;
    for &c in s.as_bytes() {
        if c == b'=' {
            break;
        }
        let v = b64val(c);
        if v < 0 {
            continue;
        }
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}
