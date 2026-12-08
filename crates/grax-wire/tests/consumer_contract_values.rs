//! Criterion 1 (story W1-9): every consumer call shape and member use of the W1 surface
//! (inventory §1a, §1b except `validate_response_size`, §1d, and the fixture descriptor types).
//!
//! Each block cites the consumer line it mirrors. A missing member, bound or type is a compile
//! error here, before the consumers themselves can build.

use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::fmt;

use grax_core::{
    DatabaseId, EdgeId, ErrorCode, LabelId, NodeId, NodeSnapshot, PropKeyId, PropMap,
    PublicPlanDocument, PublicPlanNode, RelTypeId, ResultCell, Value,
};
use grax_wire::fixtures::{FixtureCase, FixtureEncoding, FixtureFamily};
use grax_wire::{
    convert_value, convert_wire_params, from_json, to_json, EntityNameResolver, WireCell, WireEdge,
    WireError, WireErrorCode, WireNode, WirePath, WirePlanArg, WirePlanDocument, WirePlanNode,
    WirePlanProfile, WireVersion, MAX_NESTING_DEPTH, MAX_VALUE_BYTES, MIN_RESPONSE_BYTES,
    WIRE_VERSION,
};
use serde::{Deserialize, Serialize};

// ---- version (inventory §1a) ---------------------------------------------------------------

/// `phase5_fixture_corpus.rs:132-145`: the version is a by-value request parameter.
fn stamp(format_version: WireVersion) -> WireVersion {
    format_version
}

#[test]
fn version_shapes() {
    // phase5_fixture_corpus.rs:308: an unsupported version built as a tuple.
    assert_ne!(stamp(WireVersion(1)), WIRE_VERSION);
    // phase5_gate.rs:612, administration.rs:20: `CURRENT` and the root const agree.
    assert_eq!(stamp(WIRE_VERSION), WireVersion::CURRENT);
    assert_eq!(WIRE_VERSION, WireVersion(2));
    // evidence.rs:14,40: the module path.
    let by_path: grax_wire::version::WireVersion = grax_wire::version::WIRE_VERSION;
    assert_eq!(by_path, WIRE_VERSION);
    // phase5_gate.rs:616,6946; grpc.rs:1311: `.0` is a `u32` and does arithmetic.
    let next: u32 = WireVersion::CURRENT.0 + 1;
    let proto_field: u32 = WIRE_VERSION.0;
    assert_eq!(next, proto_field + 1);
    // plan_rendering.rs:120 (`"Segment 0:"`, a literal the member scan keeps): the `0:` form.
    let WireVersion { 0: two } = WIRE_VERSION;
    assert_eq!(two, 2);
    // phase5_gate.rs:7207: `.0` inside `json!`.
    let body = serde_json::json!({ "format_version": WIRE_VERSION.0 });
    assert_eq!(body.to_string(), r#"{"format_version":2}"#);
    // evidence.rs:40: the wire shape is a bare JSON number.
    assert_eq!(to_json(&WIRE_VERSION).unwrap(), "2");
    assert_eq!(from_json::<WireVersion>("1").unwrap(), WireVersion(1));
    // remote_backend.rs:4069-4070,4231: a future version encodes as its full `u32`.
    assert_eq!(to_json(&WireVersion(u32::MAX)).unwrap(), "4294967295");
}

// ---- size constants (inventory §1a) --------------------------------------------------------

/// `http.rs:689`: the response cap is a `usize`.
fn router(max_response_bytes: usize) -> usize {
    max_response_bytes
}

/// `grpc.rs:4688-4703`: a plan chain `remaining` levels deep.
fn chain(remaining: usize) -> WirePlanNode {
    WirePlanNode {
        id: remaining as u64,
        name: "Nested".to_owned(),
        args: vec![],
        children: (remaining > 0)
            .then(|| chain(remaining - 1))
            .into_iter()
            .collect(),
        profile: Some(WirePlanProfile {
            rows: 1,
            work: 2,
            time_coarse: "3".to_owned(),
        }),
    }
}

#[test]
fn size_constant_shapes() {
    // phase5_fixture_corpus.rs:330-334; phase5_gate.rs:3736,8037; listener.rs:164.
    assert_eq!(router(MIN_RESPONSE_BYTES), 192);
    assert_eq!(
        "x".repeat(grax_wire::MIN_RESPONSE_BYTES).len() + 30,
        MIN_RESPONSE_BYTES + 30
    );
    assert!(router(MIN_RESPONSE_BYTES - 1) < MIN_RESPONSE_BYTES);
    // spec :370: the minimal committed acknowledgement fits within the floor.
    let committed = r#"{"format_version":2,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"committed"}}"#;
    assert!(committed.len() < MIN_RESPONSE_BYTES);

    // phase5_gate.rs:677,984-992; local_open_dispatch.rs:6279 (`cell::` path).
    assert_eq!(MAX_NESTING_DEPTH, 64);
    assert_eq!(grax_wire::cell::MAX_NESTING_DEPTH, MAX_NESTING_DEPTH);
    let too_deep = format!(
        "{}0{}",
        "[".repeat(MAX_NESTING_DEPTH + 1),
        "]".repeat(MAX_NESTING_DEPTH + 1)
    );
    assert_eq!(
        from_json::<WireCell>(&too_deep).unwrap_err(),
        WireError::NestingTooDeep
    );
    let mut too_deep_cell = WireCell::Int(0);
    for _ in 0..=MAX_NESTING_DEPTH {
        too_deep_cell = WireCell::List(vec![too_deep_cell]);
    }
    assert_eq!(
        to_json(&too_deep_cell).unwrap_err(),
        WireError::NestingTooDeep
    );
    // grpc.rs:4710-4712.
    let over_deep = WirePlanDocument {
        segments: vec![chain(grax_wire::MAX_NESTING_DEPTH + 1)],
    };
    assert_eq!(over_deep.validate(), Err(WireError::NestingTooDeep));

    // phase5_gate.rs:1000-1007,7305.
    const OVERSIZE: usize = MAX_VALUE_BYTES + 4096;
    assert_eq!(MAX_VALUE_BYTES, 1 << 20);
    assert_eq!("x".repeat(OVERSIZE).len() - 4096, MAX_VALUE_BYTES);
    let oversized = format!("\"{}\"", "x".repeat(MAX_VALUE_BYTES + 1));
    assert_eq!(
        from_json::<WireCell>(&oversized).unwrap_err(),
        WireError::ValueTooLarge
    );

    // capabilities.rs:13-16,271-274: grax-core's consts, re-exported.
    let capability_limits: [usize; 5] = [
        grax_wire::MAX_CAPABILITY_ENTRIES,
        grax_wire::MAX_CAPABILITY_ID_BYTES,
        grax_wire::MAX_CAPABILITY_METADATA_ENTRIES,
        grax_wire::MAX_CAPABILITY_METADATA_KEY_BYTES,
        grax_wire::MAX_CAPABILITY_METADATA_VALUE_BYTES,
    ];
    assert_eq!(
        capability_limits,
        [
            grax_core::MAX_CAPABILITY_ENTRIES,
            grax_core::MAX_CAPABILITY_ID_BYTES,
            grax_core::MAX_CAPABILITY_METADATA_ENTRIES,
            grax_core::MAX_CAPABILITY_METADATA_KEY_BYTES,
            grax_core::MAX_CAPABILITY_METADATA_VALUE_BYTES,
        ]
    );
    assert_eq!(
        "a".repeat(grax_wire::MAX_CAPABILITY_ID_BYTES).len(),
        grax_core::MAX_CAPABILITY_ID_BYTES
    );
}

// ---- errors (inventory §1a) ----------------------------------------------------------------

/// `grax-cli/src/machine_render.rs:10-15`, `error.rs:62`: what `#[from] WireError` expands to.
#[derive(Debug)]
enum RenderError {
    Conversion(WireError),
}

impl fmt::Display for RenderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RenderError::Conversion(error) => write!(f, "conversion failed: {error}"),
        }
    }
}

impl Error for RenderError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            RenderError::Conversion(error) => Some(error),
        }
    }
}

impl From<WireError> for RenderError {
    fn from(error: WireError) -> Self {
        RenderError::Conversion(error)
    }
}

/// `resolver.rs:178-179`: shorthand construction from a `u32` id.
fn unresolved_wire(kind: &'static str, id: u32) -> WireError {
    WireError::UnresolvedName { kind, id }
}

#[test]
fn wire_error_shapes() {
    // error.rs (WireError variants, inventory §1a).
    let every = [
        unresolved_wire("label", LabelId(7).get()),
        WireError::Codec("bad".to_string()),
        WireError::ResponseBufferOverflow,
        WireError::ValueTooLarge,
        WireError::NestingTooDeep,
        WireError::InvalidEntity,
        WireError::InvalidTaggedInt,
        WireError::InvalidEnvelope,
        WireError::UnsupportedVersion,
        WireError::UnknownTag,
        WireError::UnknownEnum,
        WireError::NonCanonicalBase64,
        WireError::MapEscapeRequired,
        WireError::DuplicateKey,
        WireError::UnsupportedValue,
    ];
    assert_eq!(every.clone().to_vec(), every.to_vec());

    // phase5_gate.rs:620,682,697,711.
    assert_eq!(
        WireError::UnsupportedVersion.code(),
        ErrorCode::UnsupportedVersion
    );
    assert_eq!(WireError::NestingTooDeep.code(), ErrorCode::InvalidArgument);
    assert_eq!(WireError::ValueTooLarge.code(), ErrorCode::InvalidArgument);
    assert_eq!(
        WireError::ResponseBufferOverflow.code(),
        ErrorCode::ResponseBufferOverflow
    );
    // grpc.rs:1330: `.map_err(|e| e.code())`.
    let failed: Result<(), WireError> = Err(WireError::InvalidEntity);
    assert_eq!(
        failed.map_err(|e| e.code()),
        Err(ErrorCode::InvalidArgument)
    );
    // http.rs:1040; grpc.rs:843.
    let parse_error = "x".parse::<u8>().unwrap_err();
    let codec = WireError::Codec(parse_error.to_string());
    assert_eq!(codec.code(), ErrorCode::CodecError);
    // machine_render.rs:105; entity_names.rs:47-69.
    let missing: Option<&str> = None;
    let id = PropKeyId(30);
    assert_eq!(
        missing.ok_or(WireError::UnresolvedName {
            kind: "property key",
            id: id.get(),
        }),
        Err(unresolved_wire("property key", 30))
    );
    // catalog_rendering.rs:135; transaction_view_rendering.rs:67.
    match RenderError::from(unresolved_wire("label", 999)) {
        RenderError::Conversion(WireError::UnresolvedName { kind, id }) => {
            let kind: &'static str = kind;
            let id: u32 = id;
            assert_eq!((kind, id), ("label", 999));
        }
        other => panic!("expected UnresolvedName, got {other:?}"),
    }
    assert!(matches!(
        unresolved_wire("label", 1),
        WireError::UnresolvedName { kind: "label", .. }
    ));
    // thiserror `#[from]`: `Display` + `Error + 'static` as a source.
    let wrapped = RenderError::from(WireError::InvalidEntity);
    let source = wrapped.source().expect("the wire error is the source");
    assert_eq!(source.to_string(), WireError::InvalidEntity.to_string());
    let boxed: Box<dyn Error + Send + Sync> = Box::new(WireError::DuplicateKey);
    assert!(!boxed.to_string().is_empty());
}

/// `remote_backend.rs:9292`; `WireErrorResponse`'s derived serde needs both fields' bounds.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct ErrorEnvelope {
    format_version: WireVersion,
    code: WireErrorCode,
}

fn well_formed_failure(code: WireErrorCode) -> ErrorEnvelope {
    ErrorEnvelope {
        format_version: WireVersion::CURRENT,
        code,
    }
}

#[test]
fn wire_error_code_shapes() {
    // http.rs:180,189; grpc.rs:206; phase5_gate.rs:5663.
    let code = ErrorCode::InvalidQuery;
    assert_eq!(WireErrorCode::from(code), WireErrorCode::InvalidQuery);
    assert_eq!(
        WireErrorCode::from(ErrorCode::InternalError),
        WireErrorCode::InternalError
    );
    // remote_backend.rs:4048: wire → core → public message.
    assert_eq!(
        grax_core::ErrorCode::from(WireErrorCode::InvalidQuery).public_message(),
        code.public_message()
    );
    // remote_backend.rs:2234: `==` against a variant; `Copy` reuse.
    let failure = well_formed_failure(WireErrorCode::IndexJobNotFound);
    assert!(failure.code == WireErrorCode::IndexJobNotFound);
    let copied = failure.code;
    assert_eq!(copied, failure.code);
    // remote_backend.rs:7627: the derived container round-trips.
    let encoded = serde_json::to_vec(&well_formed_failure(WireErrorCode::Busy)).unwrap();
    assert_eq!(
        std::str::from_utf8(&encoded).unwrap(),
        r#"{"format_version":2,"code":"BUSY"}"#
    );
    let decoded: ErrorEnvelope = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, well_formed_failure(WireErrorCode::Busy));
}

// ---- cells and entities (inventory §1b) ----------------------------------------------------

/// `presentation.rs:233-262`: an exhaustive match over all 11 variants and their payload types.
fn wire_cell_table_text(cell: &WireCell) -> Result<String, RenderError> {
    Ok(match cell {
        WireCell::Null => "null".to_owned(),
        WireCell::Bool(b) => {
            let b: bool = *b;
            b.to_string()
        }
        WireCell::Int(i) => {
            let i: i64 = *i;
            i.to_string()
        }
        WireCell::Float(f) => {
            let f: f64 = *f;
            f.to_string()
        }
        WireCell::Str(s) => s.clone(),
        WireCell::Bytes(b) => {
            let b: Vec<u8> = b.clone();
            format!("{b:?}")
        }
        WireCell::List(items) => {
            let mut texts = Vec::with_capacity(items.len());
            for item in items {
                texts.push(wire_cell_table_text(item)?);
            }
            format!("[{}]", texts.join(", "))
        }
        WireCell::Map(entries) => {
            let mut parts = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                let key: &String = key;
                parts.push(format!("{key}: {}", wire_cell_table_text(value)?));
            }
            format!("{{{}}}", parts.join(", "))
        }
        WireCell::Node(node) => {
            let mut out = String::from("(");
            for label in &node.labels {
                out.push(':');
                out.push_str(label);
            }
            if !node.props.is_empty() {
                for (i, (key, value)) in node.props.iter().enumerate() {
                    out.push_str(if i > 0 { ", " } else { " {" });
                    out.push_str(key);
                    out.push(':');
                    out.push_str(&wire_cell_table_text(value)?);
                }
                out.push('}');
            }
            out.push(')');
            out
        }
        WireCell::Edge(edge) => format!("[:{}]", &edge.ty),
        // presentation.rs:261: `?` through `From<WireError>`.
        WireCell::Path(_) => to_json(cell)?,
    })
}

/// `phase6_gate.rs:1985-2035`: a derived `PartialEq` over wire rows.
#[derive(Debug, PartialEq)]
struct CanonicalProjection {
    columns: Vec<String>,
    rows: Vec<Vec<WireCell>>,
}

fn from_rows(columns: &[String], rows: &[Vec<WireCell>]) -> CanonicalProjection {
    CanonicalProjection {
        columns: columns.to_vec(),
        rows: rows.to_vec(),
    }
}

#[test]
fn cell_variant_shapes() {
    // phase6_gate.rs:2754,2810-2840.
    use grax_wire::WireCell::{Float, Int, List, Map, Node, Null, Str};
    let rows = vec![
        vec![Int(1)],
        vec![
            Float(1.5),
            grax_wire::WireCell::Bool(true),
            Str("x".into()),
            Null,
        ],
        vec![List(vec![List(vec![Int(1), Int(2)]), List(vec![Int(3)])])],
        vec![Map(BTreeMap::from([("k".to_owned(), Float(f64::NAN))]))],
    ];
    let columns = vec!["value".to_string()];
    // A NaN cell compares equal to itself (bitwise floats).
    assert_eq!(from_rows(&columns, &rows), from_rows(&columns, &rows));
    let node_matches = |cell: &WireCell, id: NodeId| match cell {
        Node(n) => n.db == DatabaseId(1) && n.id == id,
        _ => false,
    };
    assert!(!node_matches(&rows[0][0], NodeId(1)));

    let texts: Vec<String> = rows
        .iter()
        .flatten()
        .chain([&WireCell::Bytes(vec![0xde, 0xad])])
        .map(|cell| wire_cell_table_text(cell).unwrap())
        .collect();
    assert_eq!(texts[0], "1");
    assert_eq!(texts[5], "[[1, 2], [3]]");
}

fn db_id() -> DatabaseId {
    DatabaseId(0x1234)
}

#[test]
fn entity_literal_shapes() {
    // phase6_gate.rs:3117-3130.
    let node_a = grax_wire::WireNode {
        db: grax_core::DatabaseId(1),
        id: grax_core::NodeId(1),
        labels: vec!["Person".to_string()],
        props: std::collections::BTreeMap::new(),
    };
    let edge_a = grax_wire::WireEdge {
        db: grax_core::DatabaseId(1),
        id: grax_core::EdgeId(1),
        ty: "KNOWS".to_string(),
        src: grax_core::NodeId(1),
        dst: grax_core::NodeId(2),
        props: std::collections::BTreeMap::new(),
    };
    // grax-cli/tests/machine_rendering.rs:553-554: the endpoint reads.
    assert_eq!((edge_a.src, edge_a.dst), (NodeId(1), NodeId(2)));
    // phase6_gate.rs:3132-3175: projection over clones, single-field mutations.
    let project = |node: &WireNode, edge: &WireEdge| {
        from_rows(
            &["cell".to_string()],
            &[vec![WireCell::List(vec![
                WireCell::Node(node.clone()),
                WireCell::Edge(edge.clone()),
            ])]],
        )
    };
    let baseline = project(&node_a, &edge_a);
    let mut node_diff_db = node_a.clone();
    node_diff_db.db = grax_core::DatabaseId(2);
    assert_ne!(baseline, project(&node_diff_db, &edge_a));
    let mut edge_diff_id = edge_a.clone();
    edge_diff_id.id = grax_core::EdgeId(2);
    assert_ne!(baseline, project(&node_a, &edge_diff_id));
    assert_eq!(
        wire_cell_table_text(&WireCell::Edge(edge_a.clone())).unwrap(),
        "[:KNOWS]"
    );

    // wire_cell_presentation.rs:197-205.
    let path = WirePath {
        db: db_id(),
        nodes: vec![NodeId(1u64), NodeId(2u64)],
        edges: vec![EdgeId(7u64)],
    };
    let cell = WireCell::Path(path.clone());
    let expected = to_json(&cell).unwrap();
    assert_eq!(wire_cell_table_text(&cell).unwrap(), expected);
    assert!(expected.contains("\"$grax\":\"path\""));
    // wire_cell_presentation.rs:238-252: a path inside node props.
    let mut props = BTreeMap::new();
    props.insert("route".to_string(), WireCell::Path(path.clone()));
    props.insert("name".to_string(), WireCell::Str("Ada".to_string()));
    let node = WireNode {
        db: db_id(),
        id: NodeId(1u64),
        labels: vec!["Person".to_string()],
        props,
    };
    let row = vec![WireCell::Node(node), WireCell::Path(path)];

    // presentation_lifetime.rs:205-218; machine_rendering.rs:863-865.
    let WireCell::Node(node) = &row[0] else {
        panic!("expected a WireCell::Node, got {:?}", row[0]);
    };
    assert_eq!(node.labels, vec!["Person".to_string()]);
    assert_eq!(
        node.props.get("name"),
        Some(&grax_wire::WireCell::Str("Ada".to_string()))
    );
    let grax_wire::WireCell::Path(path) = &row[1] else {
        panic!("expected a WireCell::Path, got {:?}", row[1]);
    };
    assert_eq!(path.db, db_id());
    assert_eq!(path.nodes, vec![NodeId(1), NodeId(2)]);
    assert_eq!(path.edges, vec![EdgeId(7)]);

    // phase5_gate.rs:10681-10735: match-and-clone over rows.
    let table = [vec![
        WireCell::Str("Ada".to_owned()),
        WireCell::Int(36),
        WireCell::List(vec![WireCell::Str("Person".to_owned())]),
        WireCell::Node(node_a.clone()),
    ]];
    let names: Vec<String> = table
        .iter()
        .map(|r| match &r[0] {
            grax_wire::WireCell::Str(s) => s.clone(),
            other => panic!("expected Str cell, got {other:?}"),
        })
        .collect();
    let ages: Vec<i64> = table
        .iter()
        .map(|r| match &r[1] {
            grax_wire::WireCell::Int(a) => *a,
            other => panic!("expected Int cell, got {other:?}"),
        })
        .collect();
    let labels: Vec<Vec<String>> = table
        .iter()
        .map(|r| match &r[2] {
            grax_wire::WireCell::List(items) => items
                .iter()
                .map(|c| match c {
                    grax_wire::WireCell::Str(s) => s.clone(),
                    other => panic!("expected Str in list, got {other:?}"),
                })
                .collect(),
            other => panic!("expected List cell, got {other:?}"),
        })
        .collect();
    let nodes: Vec<grax_wire::WireNode> = table
        .iter()
        .map(|r| match &r[3] {
            grax_wire::WireCell::Node(n) => n.clone(),
            other => panic!("expected Node cell, got {other:?}"),
        })
        .collect();
    assert_eq!((names, ages), (vec!["Ada".to_owned()], vec![36]));
    assert_eq!(labels, vec![vec!["Person".to_owned()]]);
    assert_eq!(nodes, vec![node_a]);
}

// ---- resolver and conversions (inventory §1b) ----------------------------------------------

/// `grax-cli/src/entity_names.rs:13-71`.
#[derive(Default)]
struct OwnedEntityNames {
    labels: BTreeMap<LabelId, Box<str>>,
    reltypes: BTreeMap<RelTypeId, Box<str>>,
    propkeys: BTreeMap<PropKeyId, Box<str>>,
}

impl EntityNameResolver for OwnedEntityNames {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        self.labels
            .get(&id)
            .map(Box::as_ref)
            .ok_or(WireError::UnresolvedName {
                kind: "label",
                id: id.get(),
            })
    }

    // grax-server/src/resolver.rs:125-130: `AsRef::as_ref` with `ok_or_else`.
    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        self.reltypes
            .get(&id)
            .map(AsRef::as_ref)
            .ok_or_else(|| unresolved_wire("relationship type", id.get()))
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        self.propkeys
            .get(&id)
            .map(Box::as_ref)
            .ok_or(WireError::UnresolvedName {
                kind: "property key",
                id: id.get(),
            })
    }
}

/// `phase5_gate.rs:759-792`: a unit-struct resolver.
struct MatrixResolver;

impl EntityNameResolver for MatrixResolver {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        match id {
            LabelId(7) => Ok("Person"),
            _ => Err(WireError::UnresolvedName {
                kind: "label",
                id: id.get(),
            }),
        }
    }

    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        Err(unresolved_wire("relationship type", id.get()))
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        match id {
            PropKeyId(9) => Ok("name"),
            _ => Err(unresolved_wire("property key", id.get())),
        }
    }
}

/// `grpc.rs:461-472`, `http.rs:1419-1427`: a `dyn` resolver, `?` into `WireError`.
fn convert_row(
    cells: &[ResultCell],
    resolver: &dyn EntityNameResolver,
) -> Result<Vec<WireCell>, WireError> {
    let mut values = Vec::with_capacity(cells.len());
    for cell in cells {
        values.push(convert_value(cell, resolver)?);
    }
    Ok(values)
}

/// `service.rs:1661`: the converted parameters' target type.
fn execute(params: HashMap<String, Value>) -> usize {
    params.len()
}

#[test]
fn resolver_and_conversion_shapes() {
    // entity_name_resolution.rs:9-23.
    let mut table = OwnedEntityNames::default();
    table.labels.insert(LabelId(7), "Person".into());
    table.propkeys.insert(PropKeyId(9), "name".into());
    let resolver: &dyn EntityNameResolver = &table;
    assert_eq!(resolver.label(LabelId(7)).unwrap(), "Person");
    assert_eq!(
        resolver.reltype(RelTypeId(20)).unwrap_err(),
        WireError::UnresolvedName {
            kind: "relationship type",
            id: 20
        }
    );

    let mut props = PropMap::new();
    props.insert(PropKeyId(9), Value::Str("Ada".to_owned()));
    let cell = ResultCell::Node(NodeSnapshot {
        db: DatabaseId(1),
        id: NodeId(42),
        labels: vec![LabelId(7)],
        props,
    });
    // presentation.rs:119-128: a concrete resolver, `map_err` into a wrapper.
    let wire = convert_value(&cell, &table)
        .map_err(RenderError::Conversion)
        .unwrap();
    // grpc.rs:463-468: the same cell through `&dyn`.
    assert_eq!(
        convert_row(std::slice::from_ref(&cell), resolver).unwrap(),
        vec![wire.clone()]
    );
    // phase5_gate.rs:836,840-856: a unit-struct resolver and a label miss.
    assert_eq!(convert_value(&cell, &MatrixResolver).unwrap(), wire);
    let unknown_label = ResultCell::Node(NodeSnapshot {
        db: DatabaseId(1),
        id: NodeId(1),
        labels: vec![LabelId(999)],
        props: PropMap::new(),
    });
    assert_eq!(
        convert_value(&unknown_label, &MatrixResolver).unwrap_err(),
        WireError::UnresolvedName {
            kind: "label",
            id: 999,
        }
    );

    // http.rs:962; grpc.rs:1329-1330.
    let params: BTreeMap<String, WireCell> =
        from_json(r#"{"n":1,"tagged":{"$grax":"int","v":"9007199254740992"}}"#).unwrap();
    let converted = convert_wire_params(&params)
        .map_err(RenderError::Conversion)
        .unwrap();
    assert_eq!(execute(converted), 2);
    let entity = convert_wire_params(&BTreeMap::from([("n".to_owned(), wire)]));
    assert_eq!(
        entity.map_err(|e| e.code()).err(),
        Some(ErrorCode::InvalidArgument)
    );
}

#[test]
fn codec_call_shapes() {
    // phase5_gate.rs:837-838,946-979: exact strings and typed rejections.
    let cell = WireCell::Map(BTreeMap::from([(
        "$grax-user".to_owned(),
        WireCell::Str("literal".to_owned()),
    )]));
    let exact = to_json(&cell).unwrap();
    assert_eq!(from_json::<WireCell>(&exact).unwrap(), cell);
    let rejections = [(r#"{"$grax":"int"}"#.to_owned(), WireError::InvalidEnvelope)];
    for (json, expected) in rejections {
        assert_eq!(
            from_json::<WireCell>(&json).unwrap_err(),
            expected,
            "{json}"
        );
    }
    // machine_rendering.rs:860: a typed-let decode from a `&String`.
    let json: String = exact.clone();
    let decoded: WireCell = from_json(&json).expect("decode failed");
    assert_eq!(decoded, cell);
    // phase5_gate.rs:1006.
    assert_eq!(
        to_json(&WireCell::Str("x".repeat(MAX_VALUE_BYTES + 1))).unwrap_err(),
        WireError::ValueTooLarge
    );
}

// ---- plan (inventory §1d) ------------------------------------------------------------------

/// `plan_rendering.rs:11-19`.
fn leaf(id: u64, name: &str) -> WirePlanNode {
    WirePlanNode {
        id,
        name: name.to_string(),
        args: Vec::new(),
        children: Vec::new(),
        profile: None,
    }
}

/// `presentation.rs:525,580-615`: field reads over a plan tree.
fn render_plan_table(plan: &WirePlanDocument) -> String {
    fn write_plan_node(lines: &mut Vec<String>, node: &WirePlanNode, depth: usize) {
        let args = node
            .args
            .iter()
            .map(|a| format!("{}={}", a.name, a.value))
            .collect::<Vec<_>>()
            .join(", ");
        let header = format!("{}{}[{}]({args})", "  ".repeat(depth), node.name, node.id);
        let line = match &node.profile {
            Some(p) => {
                let nanos: u128 = p.time_coarse.parse().expect("canonical decimal");
                format!("{header} rows={} work={} time={nanos}ns", p.rows, p.work)
            }
            None => header,
        };
        lines.push(line);
        for child in &node.children {
            write_plan_node(lines, child, depth + 1);
        }
    }
    let mut lines = Vec::new();
    for segment in &plan.segments {
        write_plan_node(&mut lines, segment, 0);
    }
    lines.join("\n")
}

/// `grpc.rs:199-201`: the partial plan travels by reference.
fn status_for(partial_plan: Option<&WirePlanDocument>) -> Option<WirePlanDocument> {
    partial_plan.cloned()
}

/// `phase5_gate.rs:755-757`.
fn wire_plan_tree_is_profiled(node: &WirePlanNode) -> bool {
    node.profile.is_some() && node.children.iter().all(wire_plan_tree_is_profiled)
}

#[test]
fn plan_shapes() {
    // plan_rendering.rs:36-65: ordered args and `..leaf(..)` struct update.
    let node = WirePlanNode {
        args: vec![WirePlanArg {
            name: "z_last".to_string(),
            value: "1".to_string(),
        }],
        profile: Some(WirePlanProfile {
            rows: 1,
            work: 1,
            time_coarse: "18446744073709551617".to_string(),
        }),
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    // embedded_compatibility.rs:70.
    let table: for<'a> fn(&'a WirePlanDocument) -> String = render_plan_table;
    assert_eq!(
        table(&plan),
        "Root[0](z_last=1) rows=1 work=1 time=18446744073709551617ns"
    );
    assert!(wire_plan_tree_is_profiled(&plan.segments[0]));

    // grpc.rs:4728-4740.
    let within = WirePlanDocument {
        segments: vec![chain(3)],
    };
    assert_eq!(status_for(Some(&within)), Some(within));

    // diagnostic.rs:42; grpc.rs:240.
    let public = PublicPlanDocument {
        segments: vec![PublicPlanNode {
            id: 7,
            name: "Root".to_owned(),
            args: Vec::new(),
            children: Vec::new(),
            profile: None,
        }],
    };
    let doc: grax_wire::WirePlanDocument = public.clone().into();
    let partial: Option<PublicPlanDocument> = Some(public);
    assert_eq!(partial.map(WirePlanDocument::from), Some(doc.clone()));
    assert_eq!(doc.segments[0], leaf(7, "Root"));
}

// ---- fixture descriptors (inventory §1i) ---------------------------------------------------

/// `grax-testkit/src/fixtures.rs:27-40`.
fn parse_family(name: &str) -> FixtureFamily {
    match name {
        "request" => FixtureFamily::Request,
        "value" => FixtureFamily::Value,
        "cell" => FixtureFamily::Cell,
        "control" => FixtureFamily::Control,
        "response" => FixtureFamily::Response,
        "ndjson" => FixtureFamily::Ndjson,
        "error" => FixtureFamily::Error,
        "health" => FixtureFamily::Health,
        "admin" => FixtureFamily::Admin,
        other => panic!("unknown fixture family {other}"),
    }
}

/// `grax-testkit/src/fixtures.rs:42-48`.
fn parse_encoding(name: &str) -> FixtureEncoding {
    match name {
        "json" => FixtureEncoding::Json,
        "protobuf" => FixtureEncoding::Protobuf,
        other => panic!("unknown fixture encoding {other}"),
    }
}

#[test]
fn fixture_descriptor_shapes() {
    // grax-testkit/src/fixtures.rs:136-149: a shorthand literal from parsed parts.
    let cases: Vec<FixtureCase> = [
        ("response.rows", "response", "json", "response/rows.json"),
        ("ndjson.row.protobuf", "ndjson", "protobuf", "ndjson/row.pb"),
    ]
    .iter()
    .map(|(id, family, encoding, path)| {
        let id = id.to_string();
        let family = parse_family(family);
        let encoding = parse_encoding(encoding);
        let path = path.to_string();
        let bytes = b"{}".to_vec();
        FixtureCase {
            family,
            encoding,
            id,
            path,
            bytes,
        }
    })
    .collect();
    let families: Vec<FixtureFamily> = [
        "request", "value", "cell", "control", "response", "ndjson", "error", "health", "admin",
    ]
    .into_iter()
    .map(parse_family)
    .collect();
    assert_eq!(families.len(), 9);

    // phase5_fixture_corpus.rs:106-110.
    let id = "response.rows";
    let found = cases.iter().find(|c| c.id == id).cloned().expect("present");
    // phase5_fixture_discovery.rs:40-78.
    let by_id: BTreeMap<&str, &FixtureCase> = cases.iter().map(|d| (d.id.as_str(), d)).collect();
    let again = by_id.get(found.id.as_str()).expect("indexed");
    assert_eq!(again.family, found.family);
    assert_eq!(again.encoding, found.encoding);
    assert_eq!(**again, found);
    assert!(cases
        .iter()
        .all(|entry| entry.path.ends_with(".json") || entry.path.ends_with(".pb")));
    // phase5_fixture_corpus.rs:217,564.
    assert_eq!(std::str::from_utf8(&found.bytes).unwrap(), "{}");
    assert_eq!(found.bytes.as_slice(), b"{}");
    let family: FixtureFamily = found.family;
    let encoding: FixtureEncoding = found.encoding;
    assert_eq!(
        (family, encoding),
        (FixtureFamily::Response, FixtureEncoding::Json)
    );
}
