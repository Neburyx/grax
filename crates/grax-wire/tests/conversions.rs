//! Criterion 4b: `convert_value` through the resolver, `convert_wire_params`, and
//! `From<PublicPlanDocument>`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use grax_core::{
    DatabaseId, EdgeId, EdgeSnapshot, LabelId, NodeId, NodeSnapshot, PathSnapshot, PropKeyId,
    PropMap, PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile, RelTypeId,
    ResultCell, Value,
};
use grax_wire::{
    convert_value, convert_wire_params, from_json, to_json, EntityNameResolver, WireCell, WireEdge,
    WireError, WireNode, WirePath, WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile,
    MAX_NESTING_DEPTH,
};

/// `phase5_gate.rs:759-792`, plus label 70 (`Admin`).
struct MatrixResolver;

impl EntityNameResolver for MatrixResolver {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        match id {
            LabelId(7) => Ok("Person"),
            LabelId(70) => Ok("Admin"),
            _ => Err(WireError::UnresolvedName {
                kind: "label",
                id: id.get(),
            }),
        }
    }

    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        match id {
            RelTypeId(8) => Ok("KNOWS"),
            _ => Err(WireError::UnresolvedName {
                kind: "relationship type",
                id: id.get(),
            }),
        }
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        match id {
            PropKeyId(9) => Ok("name"),
            PropKeyId(10) => Ok("since"),
            _ => Err(WireError::UnresolvedName {
                kind: "property key",
                id: id.get(),
            }),
        }
    }
}

/// Fails every lookup, so a conversion through it proves no name was needed.
struct NoNames;

impl EntityNameResolver for NoNames {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Err(WireError::InvalidEnvelope)
    }

    fn reltype(&self, _: RelTypeId) -> Result<&str, WireError> {
        Err(WireError::InvalidEnvelope)
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Err(WireError::InvalidEnvelope)
    }
}

/// Resolves every property key to the same name.
struct OneName;

impl EntityNameResolver for OneName {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Ok("L")
    }

    fn reltype(&self, _: RelTypeId) -> Result<&str, WireError> {
        Ok("T")
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Ok("same")
    }
}

const DB: DatabaseId = DatabaseId(0x1234);

fn props(entries: &[(u32, Value)]) -> PropMap {
    entries
        .iter()
        .map(|(key, value)| (PropKeyId(*key), value.clone()))
        .collect()
}

fn node(labels: &[u32], props: PropMap) -> ResultCell {
    ResultCell::Node(NodeSnapshot {
        db: DB,
        id: NodeId(42),
        labels: labels.iter().copied().map(LabelId).collect(),
        props,
    })
}

fn edge(ty: u32, props: PropMap) -> ResultCell {
    ResultCell::Edge(EdgeSnapshot {
        db: DB,
        id: EdgeId(5),
        ty: RelTypeId(ty),
        src: NodeId(42),
        dst: NodeId(43),
        props,
    })
}

fn path(nodes: &[u64], edges: &[u64]) -> ResultCell {
    ResultCell::Path(PathSnapshot {
        db: DB,
        nodes: nodes.iter().copied().map(NodeId).collect(),
        edges: edges.iter().copied().map(EdgeId).collect(),
    })
}

/// `phase5_gate.rs:794-830`.
fn matrix_cells() -> ResultCell {
    let ada = node(&[7], props(&[(9, Value::Str("Ada".to_owned()))]));
    ResultCell::List(vec![
        ResultCell::Value(Value::Null),
        ResultCell::Value(Value::Bool(true)),
        ResultCell::Value(Value::Int(7)),
        ResultCell::Value(Value::Float(1.5)),
        ResultCell::Value(Value::Str("plain".to_owned())),
        ResultCell::Value(Value::Bytes(vec![0, 1, 2, 255])),
        ada.clone(),
        edge(8, props(&[(10, Value::Int(2026))])),
        path(&[42, 43], &[5]),
        ResultCell::List(vec![ada]),
    ])
}

fn wire_map(entries: Vec<(&str, WireCell)>) -> BTreeMap<String, WireCell> {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn unresolved(kind: &'static str, id: u32) -> WireError {
    WireError::UnresolvedName { kind, id }
}

/// `Value` has no `PartialEq` by design; floats compare bitwise here.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Int(a), Value::Int(b)) => a == b,
        (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
        (Value::Str(a), Value::Str(b)) => a == b,
        (Value::Bytes(a), Value::Bytes(b)) => a == b,
        (Value::List(a), Value::List(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Map(a), Value::Map(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((ka, va), (kb, vb))| ka == kb && same(va, vb))
        }
        _ => false,
    }
}

fn assert_params(actual: &HashMap<String, Value>, expected: &[(&str, Value)]) {
    assert_eq!(actual.len(), expected.len(), "{actual:?}");
    for (name, value) in expected {
        let got = &actual[*name];
        assert!(same(got, value), "{name}: {got:?} != {value:?}");
    }
}

#[test]
fn resultcell_matrix_converts_byte_exact() {
    let expected = r#"[null,true,7,1.5,"plain",{"$grax":"bytes","v":"AAEC/w=="},{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}},{"$grax":"edge","v":{"db":"00000000000000000000000000001234","id":"5","type":"KNOWS","src":"42","dst":"43","props":{"since":2026}}},{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42","43"],"edges":["5"]}},[{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}}]]"#;
    let wire = convert_value(&matrix_cells(), &MatrixResolver).unwrap();
    assert_eq!(to_json(&wire).unwrap(), expected);
    assert_eq!(from_json::<WireCell>(expected).unwrap(), wire);

    let resolver: &dyn EntityNameResolver = &MatrixResolver;
    assert_eq!(convert_value(&matrix_cells(), resolver).unwrap(), wire);
}

#[test]
fn every_variant_converts() {
    let inner = BTreeMap::from([
        ("$grax".to_owned(), Value::Int(1)),
        ("k".to_owned(), Value::List(vec![Value::Null])),
    ]);
    let values = [
        (Value::Null, WireCell::Null),
        (Value::Bool(false), WireCell::Bool(false)),
        (Value::Int(i64::MIN), WireCell::Int(i64::MIN)),
        (Value::Float(-0.0), WireCell::Float(-0.0)),
        (Value::Float(f64::NAN), WireCell::Float(f64::NAN)),
        (Value::Str("s".to_owned()), WireCell::Str("s".to_owned())),
        (Value::Bytes(vec![9]), WireCell::Bytes(vec![9])),
        (
            Value::List(vec![Value::Int(1), Value::List(vec![])]),
            WireCell::List(vec![WireCell::Int(1), WireCell::List(vec![])]),
        ),
        (
            Value::Map(inner),
            WireCell::Map(wire_map(vec![
                ("$grax", WireCell::Int(1)),
                ("k", WireCell::List(vec![WireCell::Null])),
            ])),
        ),
    ];
    for (value, expected) in values {
        assert_eq!(
            convert_value(&ResultCell::Value(value), &NoNames).unwrap(),
            expected
        );
    }

    let wire_node = WireCell::Node(WireNode {
        db: DB,
        id: NodeId(42),
        labels: vec!["Admin".to_owned(), "Person".to_owned()],
        props: wire_map(vec![
            ("name", WireCell::Str("Ada".to_owned())),
            ("since", WireCell::Int(1)),
        ]),
    });
    let wire_edge = WireCell::Edge(WireEdge {
        db: DB,
        id: EdgeId(5),
        ty: "KNOWS".to_owned(),
        src: NodeId(42),
        dst: NodeId(43),
        props: BTreeMap::new(),
    });
    let cells = [
        (
            node(
                &[70, 7],
                props(&[(10, Value::Int(1)), (9, Value::Str("Ada".to_owned()))]),
            ),
            wire_node.clone(),
        ),
        (edge(8, PropMap::new()), wire_edge.clone()),
        (
            path(&[42], &[]),
            WireCell::Path(WirePath {
                db: DB,
                nodes: vec![NodeId(42)],
                edges: vec![],
            }),
        ),
        (
            ResultCell::List(vec![ResultCell::Value(Value::Null)]),
            WireCell::List(vec![WireCell::Null]),
        ),
        (
            ResultCell::Map(BTreeMap::from([
                (
                    "n".to_owned(),
                    node(
                        &[70, 7],
                        props(&[(9, Value::Str("Ada".to_owned())), (10, Value::Int(1))]),
                    ),
                ),
                (
                    "es".to_owned(),
                    ResultCell::List(vec![edge(8, PropMap::new())]),
                ),
            ])),
            WireCell::Map(wire_map(vec![
                ("n", wire_node),
                ("es", WireCell::List(vec![wire_edge])),
            ])),
        ),
    ];
    for (cell, expected) in cells {
        assert_eq!(convert_value(&cell, &MatrixResolver).unwrap(), expected);
    }
}

#[test]
fn resolver_misses_are_the_three_unresolved_name_kinds() {
    let resolver: &dyn EntityNameResolver = &MatrixResolver;
    let cases = [
        (node(&[999], PropMap::new()), unresolved("label", 999)),
        (
            node(&[7], props(&[(11, Value::Null)])),
            unresolved("property key", 11),
        ),
        (
            edge(12, PropMap::new()),
            unresolved("relationship type", 12),
        ),
        (
            edge(8, props(&[(u32::MAX, Value::Null)])),
            unresolved("property key", u32::MAX),
        ),
        (
            ResultCell::List(vec![
                ResultCell::Value(Value::Int(1)),
                node(&[u32::MAX], PropMap::new()),
            ]),
            unresolved("label", u32::MAX),
        ),
        (
            ResultCell::Map(BTreeMap::from([(
                "k".to_owned(),
                ResultCell::List(vec![edge(13, PropMap::new())]),
            )])),
            unresolved("relationship type", 13),
        ),
        // Labels are resolved before properties.
        (
            node(&[7, 998], props(&[(14, Value::Null)])),
            unresolved("label", 998),
        ),
        // A type is resolved before properties.
        (
            edge(15, props(&[(16, Value::Null)])),
            unresolved("relationship type", 15),
        ),
    ];
    for (cell, expected) in cases {
        assert_eq!(convert_value(&cell, resolver).unwrap_err(), expected);
    }
}

#[test]
fn paths_convert_without_resolver_or_count_check() {
    let valid = convert_value(&path(&[42, 43], &[5]), &NoNames).unwrap();
    assert_eq!(valid.validate(), Ok(()));

    for (nodes, edges) in [(&[1][..], &[1][..]), (&[], &[]), (&[1, 2, 3], &[1])] {
        let converted = convert_value(&path(nodes, edges), &NoNames).unwrap();
        assert_eq!(
            converted,
            WireCell::Path(WirePath {
                db: DB,
                nodes: nodes.iter().copied().map(NodeId).collect(),
                edges: edges.iter().copied().map(EdgeId).collect(),
            })
        );
        assert_eq!(to_json(&converted), Err(WireError::InvalidEntity));
        assert_eq!(converted.validate(), Err(WireError::InvalidEntity));
    }
}

#[test]
fn duplicate_resolved_property_names_are_rejected() {
    let two = props(&[(9, Value::Int(1)), (10, Value::Int(2))]);
    assert_eq!(
        convert_value(&node(&[], two.clone()), &OneName),
        Err(WireError::InvalidEntity)
    );
    assert_eq!(
        convert_value(&edge(8, two), &OneName),
        Err(WireError::InvalidEntity)
    );
    assert!(convert_value(&node(&[], props(&[(9, Value::Int(1))])), &OneName).is_ok());
}

#[test]
fn wire_params_convert_natives_and_tags() {
    let json = r#"{"b":true,"big":{"$grax":"int","v":"9007199254740992"},"bytes":{"$grax":"bytes","v":"AAEC/w=="},"esc":{"$grax":"map","v":{"$grax":[1,{"x":null}]}},"f":1.5,"i":-3,"n":null,"nan":{"$grax":"f64","v":"nan"},"nested":{"l":[[2],{"m":"s"}]},"nz":{"$grax":"f64","v":"-0"},"s":"t"}"#;
    let params = from_json::<BTreeMap<String, WireCell>>(json).unwrap();
    let converted = convert_wire_params(&params).unwrap();
    assert_params(
        &converted,
        &[
            ("b", Value::Bool(true)),
            ("big", Value::Int(9_007_199_254_740_992)),
            ("bytes", Value::Bytes(vec![0, 1, 2, 255])),
            (
                "esc",
                Value::Map(BTreeMap::from([(
                    "$grax".to_owned(),
                    Value::List(vec![
                        Value::Int(1),
                        Value::Map(BTreeMap::from([("x".to_owned(), Value::Null)])),
                    ]),
                )])),
            ),
            ("f", Value::Float(1.5)),
            ("i", Value::Int(-3)),
            ("n", Value::Null),
            ("nan", Value::Float(f64::NAN)),
            (
                "nested",
                Value::Map(BTreeMap::from([(
                    "l".to_owned(),
                    Value::List(vec![
                        Value::List(vec![Value::Int(2)]),
                        Value::Map(BTreeMap::from([(
                            "m".to_owned(),
                            Value::Str("s".to_owned()),
                        )])),
                    ]),
                )])),
            ),
            ("nz", Value::Float(-0.0)),
            ("s", Value::Str("t".to_owned())),
        ],
    );
    assert!(!same(&converted["nz"], &Value::Float(0.0)));
    assert!(convert_wire_params(&BTreeMap::new()).unwrap().is_empty());
}

#[test]
fn wire_params_reject_entities_at_any_depth() {
    let entities = [
        convert_value(&node(&[7], PropMap::new()), &MatrixResolver).unwrap(),
        convert_value(&edge(8, PropMap::new()), &MatrixResolver).unwrap(),
        convert_value(&path(&[42], &[]), &NoNames).unwrap(),
    ];
    for entity in entities {
        let in_list = WireCell::List(vec![WireCell::Int(1), entity.clone()]);
        let in_map = WireCell::Map(wire_map(vec![("a", WireCell::Null), ("e", entity.clone())]));
        let list_in_map = WireCell::Map(wire_map(vec![("l", in_list.clone())]));
        let deepest =
            (0..MAX_NESTING_DEPTH).fold(entity.clone(), |cell, _| WireCell::List(vec![cell]));
        assert_eq!(deepest.validate(), Ok(()));
        for cell in [entity, in_list, in_map, list_in_map, deepest] {
            let params = wire_map(vec![("ok", WireCell::Int(1)), ("p", cell)]);
            assert_eq!(
                convert_wire_params(&params).unwrap_err(),
                WireError::InvalidEntity
            );
        }
    }

    let decoded = from_json::<BTreeMap<String, WireCell>>(
        r#"{"a":1,"p":[{"x":{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["1"],"edges":[]}}}]}"#,
    )
    .unwrap();
    assert_eq!(
        convert_wire_params(&decoded).unwrap_err(),
        WireError::InvalidEntity
    );
}

fn public_node(
    id: u64,
    name: &str,
    children: Vec<PublicPlanNode>,
    profile: Option<Duration>,
) -> PublicPlanNode {
    PublicPlanNode {
        id,
        name: name.to_owned(),
        args: vec![
            PublicPlanArg {
                name: "z".to_owned(),
                value: "1".to_owned(),
            },
            PublicPlanArg {
                name: "a".to_owned(),
                value: "2".to_owned(),
            },
        ],
        children,
        profile: profile.map(|time_coarse| PublicPlanProfile {
            rows: id + 1,
            work: id + 2,
            time_coarse,
        }),
    }
}

fn wire_node(
    id: u64,
    name: &str,
    children: Vec<WirePlanNode>,
    time_coarse: Option<&str>,
) -> WirePlanNode {
    WirePlanNode {
        id,
        name: name.to_owned(),
        args: vec![
            WirePlanArg {
                name: "z".to_owned(),
                value: "1".to_owned(),
            },
            WirePlanArg {
                name: "a".to_owned(),
                value: "2".to_owned(),
            },
        ],
        children,
        profile: time_coarse.map(|time_coarse| WirePlanProfile {
            rows: id + 1,
            work: id + 2,
            time_coarse: time_coarse.to_owned(),
        }),
    }
}

#[test]
fn public_plan_document_converts() {
    let public = PublicPlanDocument {
        segments: vec![
            public_node(
                0,
                "Root",
                vec![
                    public_node(1, "Child", vec![], None),
                    public_node(
                        2,
                        "Wide",
                        vec![public_node(
                            3,
                            "Leaf",
                            vec![],
                            Some(Duration::new(18_446_744_073, 709_551_617)),
                        )],
                        Some(Duration::ZERO),
                    ),
                ],
                Some(Duration::from_nanos(12_000_000_345)),
            ),
            public_node(4, "Second", vec![], Some(Duration::MAX)),
        ],
    };
    let expected = WirePlanDocument {
        segments: vec![
            wire_node(
                0,
                "Root",
                vec![
                    wire_node(1, "Child", vec![], None),
                    wire_node(
                        2,
                        "Wide",
                        vec![wire_node(3, "Leaf", vec![], Some("18446744073709551617"))],
                        Some("0"),
                    ),
                ],
                Some("12000000345"),
            ),
            wire_node(4, "Second", vec![], Some("18446744073709551615999999999")),
        ],
    };
    assert_eq!(WirePlanDocument::from(public.clone()), expected);
    let converted: WirePlanDocument = public.into();
    assert_eq!(converted, expected);

    let json = to_json(&converted).unwrap();
    assert!(json.contains(
        r#"{"id":1,"name":"Child","args":[{"name":"z","value":"1"},{"name":"a","value":"2"}],"children":[]}"#
    ));
    assert!(!json.contains("null"));
    assert_eq!(from_json::<WirePlanDocument>(&json).unwrap(), converted);
}
