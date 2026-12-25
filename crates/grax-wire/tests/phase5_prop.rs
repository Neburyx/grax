//! W5 criterion 5 (spec :858-893): `wire_parity_embedded_json_protobuf` (piece 5a) and
//! `wire_error_code_parity_http_grpc` (piece 5b). A generated logical case or failure is sent
//! through every encoding the server uses for it, each result is folded by `consume_*`, and each is
//! compared with one test-local expectation, never with another encoding. Protobuf and failures are
//! held to exact equality; JSON successes to bit equality with every NaN equal.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use grax_core::{
    DatabaseId, EdgeId, EdgeSnapshot, ErrorCode, IndexJobState, LabelId, NodeId, NodeSnapshot,
    PathSnapshot, PropKeyId, PropMap, PublicPlanArg, PublicPlanDocument, PublicPlanNode,
    PublicPlanProfile, RelTypeId, ResultCell, StatementFailure, StatementOutcome, Value,
};
use grax_wire::proto::{self, row_batch::Body as Frame};
use grax_wire::{
    consume_json_failure, consume_json_ndjson_read, consume_json_response, consume_proto_failure,
    consume_proto_run, convert_failure, convert_outcome, decode_error_response, decode_response,
    encode_ndjson_record, from_json, to_json, ConsumerFailure, ConsumerOutcome, EntityNameResolver,
    ReadOutcome, WireCell, WireEdge, WireEffectiveDeadline, WireError, WireErrorCode,
    WireIndexJobState, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireNode, WirePlanArg,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle, WireResponse,
    WireResponseBody, WireTerminalBody, WireTerminalEnvelope, WireTerminalStats, WireVersion,
    WIRE_VERSION,
};
use proptest::collection::{btree_map, vec};
use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::RngSeed;
use prost::Message;

/// The U-44 carrier bounds, copied from `tests/proto_values.rs`, where
/// `protobuf_decodable_depth_is_measured` measures them; `consumer_contract_proto.rs` checks the
/// copies agree. The checked response converter refuses one level more (H1).
const PROTOBUF_DECODABLE_LIST_DEPTH: usize = 48;
const PROTOBUF_DECODABLE_MAP_DEPTH: usize = 32;
/// A list level costs 2 protobuf message levels and a map or entity level 3; both bounds spend the
/// same budget, so any mix within it decodes.
const MIXED_MESSAGE_BUDGET: usize = 96;
const _: () = assert!(2 * PROTOBUF_DECODABLE_LIST_DEPTH == MIXED_MESSAGE_BUDGET);
const _: () = assert!(3 * PROTOBUF_DECODABLE_MAP_DEPTH == MIXED_MESSAGE_BUDGET);

const NAN_PAYLOAD: u64 = 0x7ff8_0000_0000_0001;

// ---- the generator's name table ---------------------------------------------------------------

const LABELS: [&str; 3] = ["Person", "City", "$graxLabel"];
const RELTYPES: [&str; 2] = ["KNOWS", "IN"];
const PROPKEYS: [&str; 3] = ["name", "age", "$graxkey"];

struct Names;

fn lookup<'a>(table: &[&'a str], id: u32, kind: &'static str) -> Result<&'a str, WireError> {
    table
        .get(id as usize)
        .copied()
        .ok_or(WireError::UnresolvedName { kind, id })
}

impl EntityNameResolver for Names {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        lookup(&LABELS, id.0, "label")
    }
    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        lookup(&RELTYPES, id.0, "relationship type")
    }
    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        lookup(&PROPKEYS, id.0, "property key")
    }
}

// ---- generators -------------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Logical {
    Rows(Vec<String>, Vec<Vec<ResultCell>>),
    Write(Vec<String>, Vec<Vec<ResultCell>>),
    Plan(PublicPlanDocument),
    Ddl(u32, u32, u32, IndexJobState),
    Committed,
}

#[derive(Clone, Debug)]
struct Case {
    logical: Logical,
    handle: WireQueryHandle,
    deadline: Option<WireEffectiveDeadline>,
}

const KEYS: &str = "[a-z]{0,3}|\\$grax[a-z]{0,3}";
const TEXT: &str = "\\PC{0,8}";

fn float() -> impl Strategy<Value = f64> {
    prop_oneof![
        3 => any::<f64>(),
        1 => select(vec![
            f64::NAN,
            f64::from_bits(NAN_PAYLOAD),
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            f64::MAX,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
        ]),
    ]
}

fn int() -> impl Strategy<Value = i64> {
    const SAFE: i64 = (1 << 53) - 1;
    prop_oneof![
        3 => any::<i64>(),
        1 => select(vec![SAFE, SAFE + 1, -SAFE, -SAFE - 1, i64::MIN, i64::MAX, 0]),
    ]
}

fn value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        int().prop_map(Value::Int),
        float().prop_map(Value::Float),
        TEXT.prop_map(Value::Str),
        vec(any::<u8>(), 0..16).prop_map(Value::Bytes),
    ];
    leaf.prop_recursive(2, 12, 3, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..3).prop_map(Value::List),
            btree_map(KEYS, inner, 0..3).prop_map(Value::Map),
        ]
    })
}

fn props() -> impl Strategy<Value = PropMap> {
    btree_map(
        (0..PROPKEYS.len() as u32).prop_map(PropKeyId),
        value(),
        0..3,
    )
}

fn entity() -> impl Strategy<Value = ResultCell> {
    prop_oneof![
        (
            any::<u128>(),
            any::<u64>(),
            vec((0..LABELS.len() as u32).prop_map(LabelId), 0..3),
            props(),
        )
            .prop_map(|(db, id, labels, props)| ResultCell::Node(NodeSnapshot {
                db: DatabaseId(db),
                id: NodeId(id),
                labels,
                props,
            })),
        (
            any::<u128>(),
            (any::<u64>(), any::<u64>(), any::<u64>()),
            0..RELTYPES.len() as u32,
            props(),
        )
            .prop_map(
                |(db, (id, src, dst), ty, props)| ResultCell::Edge(EdgeSnapshot {
                    db: DatabaseId(db),
                    id: EdgeId(id),
                    ty: RelTypeId(ty),
                    src: NodeId(src),
                    dst: NodeId(dst),
                    props,
                })
            ),
        (any::<u128>(), vec(any::<u64>(), 1..4), any::<u64>()).prop_map(|(db, nodes, seed)| {
            let edges = (1..nodes.len() as u64)
                .map(|i| EdgeId(seed.wrapping_add(i)))
                .collect();
            ResultCell::Path(PathSnapshot {
                db: DatabaseId(db),
                nodes: nodes.into_iter().map(NodeId).collect(),
                edges,
            })
        }),
    ]
}

/// At most 3 cell levels over an entity level over 2 value levels: far inside the carve-out, and
/// every cell is a few hundred bytes at most, far below `MAX_VALUE_BYTES` in both encodings.
fn cell() -> impl Strategy<Value = ResultCell> {
    let leaf = prop_oneof![value().prop_map(ResultCell::Value), entity()];
    leaf.prop_recursive(3, 16, 3, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..3).prop_map(ResultCell::List),
            btree_map(KEYS, inner, 0..3).prop_map(ResultCell::Map),
        ]
    })
}

fn table() -> impl Strategy<Value = (Vec<String>, Vec<Vec<ResultCell>>)> {
    (0usize..4).prop_flat_map(|width| {
        (
            vec("\\PC{1,6}", width..=width),
            vec(vec(cell(), width..=width), 0..4),
        )
    })
}

fn plan_node(profiled: bool) -> impl Strategy<Value = PublicPlanNode> {
    let node = move |children: BoxedStrategy<Vec<PublicPlanNode>>| {
        (
            any::<u64>(),
            "[A-Za-z]{1,8}",
            vec(("[a-z]{1,4}", TEXT), 0..2),
            children,
            (any::<u64>(), any::<u64>(), any::<u64>()),
        )
            .prop_map(move |(id, name, args, children, (rows, work, nanos))| {
                PublicPlanNode {
                    id,
                    name,
                    args: args
                        .into_iter()
                        .map(|(name, value)| PublicPlanArg { name, value })
                        .collect(),
                    children,
                    profile: profiled.then(|| PublicPlanProfile {
                        rows,
                        work,
                        time_coarse: Duration::from_nanos(nanos),
                    }),
                }
            })
    };
    node(Just(vec![]).boxed()).prop_recursive(3, 8, 2, move |inner| node(vec(inner, 0..3).boxed()))
}

/// Uniformly profiled or unprofiled, as the server emits plans.
fn plan() -> impl Strategy<Value = PublicPlanDocument> {
    any::<bool>().prop_flat_map(|profiled| {
        vec(plan_node(profiled), 1..3).prop_map(|segments| PublicPlanDocument { segments })
    })
}

const STATES: [(IndexJobState, WireIndexJobState); 6] = [
    (IndexJobState::Building, WireIndexJobState::Building),
    (IndexJobState::Online, WireIndexJobState::Online),
    (IndexJobState::Failed, WireIndexJobState::Failed),
    (IndexJobState::Cancelled, WireIndexJobState::Cancelled),
    (IndexJobState::Dropping, WireIndexJobState::Dropping),
    (IndexJobState::Removed, WireIndexJobState::Removed),
];

fn logical() -> impl Strategy<Value = Logical> {
    prop_oneof![
        table().prop_map(|(columns, rows)| Logical::Rows(columns, rows)),
        table().prop_map(|(columns, rows)| Logical::Write(columns, rows)),
        plan().prop_map(Logical::Plan),
        (any::<u32>(), any::<u32>(), any::<u32>(), 0..STATES.len()).prop_map(
            |(job, index, generation, s)| Logical::Ddl(job, index, generation, STATES[s].0)
        ),
        Just(Logical::Committed),
    ]
}

fn case() -> impl Strategy<Value = Case> {
    (
        logical(),
        any::<[u8; 16]>(),
        proptest::option::of((any::<u64>(), any::<bool>())),
    )
        .prop_map(|(logical, handle, deadline)| Case {
            logical,
            handle: WireQueryHandle::from_bytes(handle),
            deadline: deadline.map(|(timeout_ms, clamped)| WireEffectiveDeadline {
                timeout_ms,
                clamped,
            }),
        })
}

// ---- the independent expectation ---------------------------------------------------------------

fn expect_value(value: &Value) -> WireCell {
    match value {
        Value::Null => WireCell::Null,
        Value::Bool(b) => WireCell::Bool(*b),
        Value::Int(n) => WireCell::Int(*n),
        Value::Float(f) => WireCell::Float(*f),
        Value::Str(s) => WireCell::Str(s.clone()),
        Value::Bytes(b) => WireCell::Bytes(b.clone()),
        Value::List(items) => WireCell::List(items.iter().map(expect_value).collect()),
        Value::Map(map) => WireCell::Map(
            map.iter()
                .map(|(k, v)| (k.clone(), expect_value(v)))
                .collect(),
        ),
    }
}

fn expect_props(props: &PropMap) -> BTreeMap<String, WireCell> {
    props
        .iter()
        .map(|(key, value)| (PROPKEYS[key.0 as usize].to_owned(), expect_value(value)))
        .collect()
}

fn expect_cell(cell: &ResultCell) -> WireCell {
    match cell {
        ResultCell::Value(value) => expect_value(value),
        ResultCell::Node(node) => WireCell::Node(WireNode {
            db: node.db,
            id: node.id,
            labels: node
                .labels
                .iter()
                .map(|l| LABELS[l.0 as usize].to_owned())
                .collect(),
            props: expect_props(&node.props),
        }),
        ResultCell::Edge(edge) => WireCell::Edge(WireEdge {
            db: edge.db,
            id: edge.id,
            ty: RELTYPES[edge.ty.0 as usize].to_owned(),
            src: edge.src,
            dst: edge.dst,
            props: expect_props(&edge.props),
        }),
        ResultCell::Path(path) => WireCell::Path(grax_wire::WirePath {
            db: path.db,
            nodes: path.nodes.clone(),
            edges: path.edges.clone(),
        }),
        ResultCell::List(items) => WireCell::List(items.iter().map(expect_cell).collect()),
        ResultCell::Map(map) => WireCell::Map(
            map.iter()
                .map(|(k, v)| (k.clone(), expect_cell(v)))
                .collect(),
        ),
    }
}

fn expect_plan_node(node: &PublicPlanNode) -> WirePlanNode {
    WirePlanNode {
        id: node.id,
        name: node.name.clone(),
        args: node
            .args
            .iter()
            .map(|arg| WirePlanArg {
                name: arg.name.clone(),
                value: arg.value.clone(),
            })
            .collect(),
        children: node.children.iter().map(expect_plan_node).collect(),
        profile: node.profile.as_ref().map(|p| WirePlanProfile {
            rows: p.rows,
            work: p.work,
            // Generated from whole `u64` nanoseconds, so this is the canonical decimal.
            time_coarse: (p.time_coarse.as_secs() as u128 * 1_000_000_000
                + u128::from(p.time_coarse.subsec_nanos()))
            .to_string(),
        }),
    }
}

fn expect_rows(rows: &[Vec<ResultCell>]) -> Vec<Vec<WireCell>> {
    rows.iter()
        .map(|row| row.iter().map(expect_cell).collect())
        .collect()
}

fn expected(logical: &Logical) -> ConsumerOutcome {
    match logical {
        Logical::Rows(columns, rows) => ConsumerOutcome::Rows {
            columns: columns.clone(),
            rows: expect_rows(rows),
            rows_returned: rows.len() as u64,
        },
        Logical::Write(columns, rows) => ConsumerOutcome::Write {
            columns: columns.clone(),
            rows: expect_rows(rows),
            rows_returned: rows.len() as u64,
        },
        Logical::Plan(plan) => ConsumerOutcome::Plan {
            plan: WirePlanDocument {
                segments: plan.segments.iter().map(expect_plan_node).collect(),
            },
        },
        Logical::Ddl(job_id, index_id, generation, state) => ConsumerOutcome::Ddl {
            job_id: *job_id,
            index_id: *index_id,
            generation: *generation,
            state: STATES.iter().find(|(s, _)| s == state).expect("listed").1,
        },
        Logical::Committed => ConsumerOutcome::Committed,
    }
}

// ---- the server-side encoders -------------------------------------------------------------------

/// The body the server would send: `convert_outcome`, or the commit-truthful `Committed` fallback.
fn server_body(logical: &Logical) -> WireResponseBody {
    let outcome = match logical.clone() {
        Logical::Rows(columns, rows) => StatementOutcome::Rows { columns, rows },
        Logical::Write(columns, rows) => StatementOutcome::Write { columns, rows },
        Logical::Plan(plan) => StatementOutcome::Plan { plan },
        Logical::Ddl(job_id, index_id, generation, state) => StatementOutcome::Ddl {
            job_id,
            index_id,
            generation,
            state,
        },
        Logical::Committed => return WireResponseBody::Committed,
    };
    convert_outcome(outcome, &Names).expect("converts").body
}

fn through_bytes(batch: &proto::RowBatch) -> proto::RowBatch {
    proto::RowBatch::decode(batch.encode_to_vec().as_slice()).expect("protobuf decodes")
}

fn json_buffered(case: &Case, body: WireResponseBody) -> ConsumerOutcome {
    let response = WireResponse {
        format_version: WireVersion::CURRENT,
        handle: Some(case.handle.clone()),
        effective_deadline: case.deadline,
        body,
    };
    let json = to_json(&response).expect("JSON encodes");
    consume_json_response(decode_response(json.as_bytes()).expect("JSON decodes")).expect("folds")
}

fn ndjson_read(case: &Case, columns: &[String], rows: &[Vec<WireCell>]) -> ReadOutcome {
    let mut records = vec![WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: columns.to_vec(),
    })];
    records.extend(rows.iter().map(|values| {
        WireNdjsonRecord::Row(WireNdjsonRow {
            values: values.clone(),
        })
    }));
    records.push(WireNdjsonRecord::Terminal(WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: Some(case.handle.clone()),
        effective_deadline: case.deadline,
        body: WireTerminalBody::Clean {
            stats: WireTerminalStats {
                rows_returned: rows.len() as u64,
            },
        },
    }));
    let text: String = records
        .iter()
        .map(|record| encode_ndjson_record(record).expect("NDJSON encodes"))
        .collect();
    let decoded = text
        .lines()
        .map(|line| from_json::<WireNdjsonRecord>(line).expect("NDJSON decodes"))
        .collect();
    consume_json_ndjson_read(decoded).expect("folds")
}

/// `grpc.rs:383-414`: a header, `Rows` frames of up to two rows, and the clean terminal.
fn proto_read(case: &Case, columns: &[String], rows: &[Vec<WireCell>]) -> ReadOutcome {
    let frame = |body| proto::RowBatch {
        format_version: WireVersion::CURRENT.0,
        handle: None,
        body: Some(body),
    };
    let mut batches = vec![frame(Frame::Header(proto::RunHeader {
        columns: columns.to_vec(),
    }))];
    batches.extend(rows.chunks(2).map(|chunk| {
        frame(Frame::Rows(proto::Rows {
            rows: chunk
                .iter()
                .map(|row| proto::Row {
                    values: row
                        .iter()
                        .map(|cell| proto::wire_cell_to_checked_value(cell).expect("checked"))
                        .collect(),
                })
                .collect(),
        }))
    }));
    batches.push(frame(Frame::Terminal(proto::TerminalEnvelope {
        format_version: WireVersion::CURRENT.0,
        handle: Some(proto::wire_query_handle_to_proto(&case.handle)),
        effective_deadline: case
            .deadline
            .as_ref()
            .map(proto::wire_effective_deadline_to_proto),
        body: Some(proto::terminal_envelope::Body::Clean(
            proto::TerminalStats {
                rows_returned: rows.len() as u64,
            },
        )),
    })));
    let decoded: Vec<proto::RowBatch> = batches.iter().map(through_bytes).collect();
    consume_proto_run(&decoded).expect("folds")
}

/// `grpc.rs:844-886` and `:429-431`: the checked unary batch (or the unchecked `Committed`
/// fallback) with the query handle attached outside the body.
fn proto_unary(case: &Case, body: &WireResponseBody) -> ReadOutcome {
    let mut batch = match body {
        WireResponseBody::Committed => proto::wire_body_to_terminal_row_batch(body),
        _ => proto::wire_body_to_terminal_row_batch_checked(body).expect("checked"),
    };
    batch.handle = Some(proto::wire_query_handle_to_proto(&case.handle));
    consume_proto_run(&[through_bytes(&batch)]).expect("folds")
}

// ---- the JSON float comparator ---------------------------------------------------------------

/// Bit equality, except that every NaN equals every NaN (JSON canonicalizes NaN, U-16).
fn json_float_eq(expected: f64, actual: f64) -> bool {
    if expected.is_nan() {
        actual.is_nan()
    } else {
        actual.to_bits() == expected.to_bits()
    }
}

fn json_eq_map(expected: &BTreeMap<String, WireCell>, actual: &BTreeMap<String, WireCell>) -> bool {
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(actual)
            .all(|((ek, ev), (ak, av))| ek == ak && json_eq_cell(ev, av))
}

fn json_eq_cells(expected: &[WireCell], actual: &[WireCell]) -> bool {
    expected.len() == actual.len() && expected.iter().zip(actual).all(|(e, a)| json_eq_cell(e, a))
}

fn json_eq_cell(expected: &WireCell, actual: &WireCell) -> bool {
    match (expected, actual) {
        (WireCell::Float(e), WireCell::Float(a)) => json_float_eq(*e, *a),
        (WireCell::List(e), WireCell::List(a)) => json_eq_cells(e, a),
        (WireCell::Map(e), WireCell::Map(a)) => json_eq_map(e, a),
        (WireCell::Node(e), WireCell::Node(a)) => {
            (e.db, e.id, &e.labels) == (a.db, a.id, &a.labels) && json_eq_map(&e.props, &a.props)
        }
        (WireCell::Edge(e), WireCell::Edge(a)) => {
            (e.db, e.id, &e.ty, e.src, e.dst) == (a.db, a.id, &a.ty, a.src, a.dst)
                && json_eq_map(&e.props, &a.props)
        }
        (e, a) => e == a,
    }
}

fn json_eq_outcome(expected: &ConsumerOutcome, actual: &ConsumerOutcome) -> bool {
    match (expected, actual) {
        (
            ConsumerOutcome::Rows {
                columns: ec,
                rows: er,
                rows_returned: en,
            },
            ConsumerOutcome::Rows {
                columns: ac,
                rows: ar,
                rows_returned: an,
            },
        )
        | (
            ConsumerOutcome::Write {
                columns: ec,
                rows: er,
                rows_returned: en,
            },
            ConsumerOutcome::Write {
                columns: ac,
                rows: ar,
                rows_returned: an,
            },
        ) => {
            ec == ac
                && en == an
                && er.len() == ar.len()
                && er.iter().zip(ar).all(|(e, a)| json_eq_cells(e, a))
        }
        (e, a) => e == a,
    }
}

fn json_eq_read(expected: &ReadOutcome, actual: &ReadOutcome) -> bool {
    match (expected, actual) {
        (
            ReadOutcome::Outcome {
                outcome: eo,
                reason: er,
                handle: eh,
                effective_deadline: ed,
            },
            ReadOutcome::Outcome {
                outcome: ao,
                reason: ar,
                handle: ah,
                effective_deadline: ad,
            },
        ) => (er, eh, ed) == (ar, ah, ad) && json_eq_outcome(eo, ao),
        (e, a) => e == a,
    }
}

// ---- the parity check -------------------------------------------------------------------------

fn read_outcome(
    outcome: ConsumerOutcome,
    handle: &WireQueryHandle,
    deadline: Option<WireEffectiveDeadline>,
) -> ReadOutcome {
    ReadOutcome::Outcome {
        outcome,
        reason: None,
        handle: Some(handle.clone()),
        effective_deadline: deadline,
    }
}

/// Every encoding the server uses for `case`, each against the one expectation.
fn check_parity(case: &Case) {
    let expected = expected(&case.logical);
    let body = server_body(&case.logical);

    let json = json_buffered(case, body.clone());
    assert!(
        json_eq_outcome(&expected, &json),
        "buffered JSON\nexpected {expected:?}\nactual   {json:?}"
    );

    match &body {
        // Reads stream on NDJSON and protobuf; a `Rows` body is never sent unary (F2).
        WireResponseBody::Rows { columns, rows, .. } => {
            let want = read_outcome(expected, &case.handle, case.deadline);
            let ndjson = ndjson_read(case, columns, rows);
            assert!(
                json_eq_read(&want, &ndjson),
                "NDJSON\nexpected {want:?}\nactual   {ndjson:?}"
            );
            assert_eq!(proto_read(case, columns, rows), want, "protobuf read");
        }
        _ => {
            let want = read_outcome(expected, &case.handle, None);
            assert_eq!(proto_unary(case, &body), want, "protobuf unary");
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        rng_seed: RngSeed::Fixed(0x5eed_0005),
        ..ProptestConfig::default()
    })]

    #[test]
    fn wire_parity_embedded_json_protobuf(case in case()) {
        check_parity(&case);
    }
}

// ---- the U-44 bounds, exactly ---------------------------------------------------------------------

fn cell_list(depth: usize, inner: ResultCell) -> ResultCell {
    (0..depth).fold(inner, |cell, _| ResultCell::List(vec![cell]))
}

fn cell_map(depth: usize, inner: ResultCell) -> ResultCell {
    (0..depth).fold(inner, |cell, _| {
        ResultCell::Map(BTreeMap::from([("k".to_owned(), cell)]))
    })
}

fn value_list(depth: usize, inner: Value) -> Value {
    (0..depth).fold(inner, |value, _| Value::List(vec![value]))
}

fn value_map(depth: usize, inner: Value) -> Value {
    (0..depth).fold(inner, |value, _| {
        Value::Map(BTreeMap::from([("k".to_owned(), value)]))
    })
}

/// The entity's own property map is one map level (W4-p3 F1).
fn entity_props(map_depth: usize) -> PropMap {
    BTreeMap::from([(PropKeyId(0), value_map(map_depth - 1, Value::Float(-0.0)))])
}

/// One cell at each U-44 bound, or `past` levels beyond it: lists, maps, a node's and an edge's
/// properties, and a mixed list/map chain at the 96-level message budget.
fn bound_cells(past: usize) -> [ResultCell; 5] {
    let leaf = || ResultCell::Value(Value::Float(f64::from_bits(NAN_PAYLOAD)));
    let (lists, maps) = (12, 8);
    assert_eq!(2 * 2 * lists + 3 * 2 * maps, MIXED_MESSAGE_BUDGET);
    [
        cell_list(PROTOBUF_DECODABLE_LIST_DEPTH + past, leaf()),
        cell_map(PROTOBUF_DECODABLE_MAP_DEPTH + past, leaf()),
        ResultCell::Node(NodeSnapshot {
            db: DatabaseId(1),
            id: NodeId(2),
            labels: vec![LabelId(0)],
            props: entity_props(PROTOBUF_DECODABLE_MAP_DEPTH + past),
        }),
        ResultCell::Edge(EdgeSnapshot {
            db: DatabaseId(1),
            id: EdgeId(3),
            ty: RelTypeId(1),
            src: NodeId(2),
            dst: NodeId(4),
            props: entity_props(PROTOBUF_DECODABLE_MAP_DEPTH + past),
        }),
        cell_list(
            lists + past,
            cell_map(
                maps,
                ResultCell::Value(value_list(lists, value_map(maps, Value::Float(1.5)))),
            ),
        ),
    ]
}

#[test]
fn u44_bound_cells_fold_on_every_pipeline() {
    for cell in bound_cells(0) {
        for logical in [
            Logical::Rows(vec!["c".to_owned()], vec![vec![cell.clone()]]),
            Logical::Write(vec!["c".to_owned()], vec![vec![cell.clone()]]),
        ] {
            check_parity(&Case {
                logical,
                handle: WireQueryHandle::from_bytes([7; 16]),
                deadline: Some(WireEffectiveDeadline {
                    timeout_ms: 30_000,
                    clamped: true,
                }),
            });
        }
    }
}

/// The bound cases are exactly at the bound. One level more is still a valid logical cell, but the
/// checked converter refuses it as `NestingTooDeep` (H1), and its raw (unchecked) `RowBatch` still
/// does not decode: the U-44 carrier gap the refusal closes.
#[test]
fn u44_cells_one_level_past_each_bound_are_refused_by_the_checked_converter() {
    for cell in bound_cells(1) {
        let wire = expect_cell(&cell);
        assert_eq!(wire.validate(), Ok(()), "{wire:?}");
        assert_eq!(
            proto::wire_cell_to_checked_value(&wire),
            Err(WireError::NestingTooDeep),
            "{wire:?}"
        );
        let batch = proto::RowBatch {
            format_version: WireVersion::CURRENT.0,
            handle: None,
            body: Some(Frame::Rows(proto::Rows {
                rows: vec![proto::Row {
                    values: vec![proto::wire_cell_to_value(&wire)],
                }],
            })),
        };
        assert!(
            proto::RowBatch::decode(batch.encode_to_vec().as_slice()).is_err(),
            "{wire:?}"
        );
    }
}

// ---- comparator self-test (division Risk 3) ------------------------------------------------------

#[test]
fn json_float_comparator_self_test() {
    let payload_nan = f64::from_bits(NAN_PAYLOAD);
    assert!(json_float_eq(1.5, 1.5));
    assert!(json_float_eq(payload_nan, f64::NAN));
    assert!(json_float_eq(f64::NEG_INFINITY, f64::NEG_INFINITY));
    assert!(!json_float_eq(-0.0, 0.0));
    assert!(!json_float_eq(0.0, -0.0));
    assert!(!json_float_eq(f64::MAX, f64::INFINITY));
    assert!(!json_float_eq(1.0, f64::from_bits(1.0f64.to_bits() + 1)));
    assert!(!json_float_eq(1.0, f64::NAN));

    let node = |f: f64| {
        WireCell::List(vec![WireCell::Node(WireNode {
            db: DatabaseId(1),
            id: NodeId(1),
            labels: vec![],
            props: BTreeMap::from([("p".to_owned(), WireCell::Float(f))]),
        })])
    };
    let rows = |f: f64| ConsumerOutcome::Rows {
        columns: vec!["c".to_owned()],
        rows: vec![vec![node(f)]],
        rows_returned: 1,
    };
    assert!(json_eq_outcome(&rows(payload_nan), &rows(f64::NAN)));
    assert!(!json_eq_outcome(&rows(-0.0), &rows(0.0)));
    let write = ConsumerOutcome::Write {
        columns: vec!["c".to_owned()],
        rows: vec![vec![node(1.0)]],
        rows_returned: 1,
    };
    assert!(!json_eq_outcome(&rows(1.0), &write));
    let props = |f: f64| BTreeMap::from([("p".to_owned(), WireCell::Float(f))]);
    let map = |f: f64| WireCell::Map(props(f));
    assert!(json_eq_cell(&map(payload_nan), &map(f64::NAN)));
    assert!(!json_eq_cell(&map(-0.0), &map(0.0)));
    let edge = |f: f64| {
        WireCell::Edge(WireEdge {
            db: DatabaseId(1),
            id: EdgeId(1),
            ty: "T".to_owned(),
            src: NodeId(1),
            dst: NodeId(2),
            props: props(f),
        })
    };
    assert!(json_eq_cell(&edge(payload_nan), &edge(f64::NAN)));
    assert!(!json_eq_cell(&edge(f64::MAX), &edge(f64::INFINITY)));
    let read = |deadline| read_outcome(rows(1.0), &WireQueryHandle::from_bytes([1; 16]), deadline);
    assert!(json_eq_read(&read(None), &read(None)));
    assert!(!json_eq_read(
        &read(None),
        &read(Some(WireEffectiveDeadline {
            timeout_ms: 1,
            clamped: false
        }))
    ));
}

// ---- piece 5b: HTTP/gRPC error-code parity ------------------------------------------------------

/// Every core code with its wire spelling, written out independently of the `From` impls.
const ALL_CODE_PAIRS: [(ErrorCode, WireErrorCode); 42] = [
    (ErrorCode::SyntaxError, WireErrorCode::SyntaxError),
    (
        ErrorCode::UnsupportedStatement,
        WireErrorCode::UnsupportedStatement,
    ),
    (
        ErrorCode::UnsupportedVersion,
        WireErrorCode::UnsupportedVersion,
    ),
    (ErrorCode::ResourceLimit, WireErrorCode::ResourceLimit),
    (
        ErrorCode::UndefinedVariable,
        WireErrorCode::UndefinedVariable,
    ),
    (ErrorCode::UnknownFunction, WireErrorCode::UnknownFunction),
    (ErrorCode::InvalidQuery, WireErrorCode::InvalidQuery),
    (ErrorCode::UnknownParameter, WireErrorCode::UnknownParameter),
    (ErrorCode::InvalidArgument, WireErrorCode::InvalidArgument),
    (ErrorCode::TypeError, WireErrorCode::TypeError),
    (
        ErrorCode::DdlRequiresAutoCommit,
        WireErrorCode::DdlRequiresAutoCommit,
    ),
    (ErrorCode::RequestTooLarge, WireErrorCode::RequestTooLarge),
    (ErrorCode::WriteTooLarge, WireErrorCode::WriteTooLarge),
    (
        ErrorCode::ArithmeticOverflow,
        WireErrorCode::ArithmeticOverflow,
    ),
    (ErrorCode::CapacityError, WireErrorCode::CapacityError),
    (ErrorCode::Cancelled, WireErrorCode::Cancelled),
    (ErrorCode::DeadlineExceeded, WireErrorCode::DeadlineExceeded),
    (ErrorCode::Busy, WireErrorCode::Busy),
    (ErrorCode::DatabaseBusy, WireErrorCode::DatabaseBusy),
    (
        ErrorCode::SchedulerAlreadyRunning,
        WireErrorCode::SchedulerAlreadyRunning,
    ),
    (
        ErrorCode::SchedulerPanicked,
        WireErrorCode::SchedulerPanicked,
    ),
    (ErrorCode::AlreadyServing, WireErrorCode::AlreadyServing),
    (
        ErrorCode::InvalidConfiguration,
        WireErrorCode::InvalidConfiguration,
    ),
    (ErrorCode::UnsupportedFile, WireErrorCode::UnsupportedFile),
    (
        ErrorCode::MigrationRequired,
        WireErrorCode::MigrationRequired,
    ),
    (ErrorCode::IoError, WireErrorCode::IoError),
    (ErrorCode::CodecError, WireErrorCode::CodecError),
    (ErrorCode::Corruption, WireErrorCode::Corruption),
    (ErrorCode::NodeNotFound, WireErrorCode::NodeNotFound),
    (ErrorCode::EdgeNotFound, WireErrorCode::EdgeNotFound),
    (ErrorCode::MissingEndpoint, WireErrorCode::MissingEndpoint),
    (ErrorCode::NodeHasEdges, WireErrorCode::NodeHasEdges),
    (
        ErrorCode::IndexEncodingError,
        WireErrorCode::IndexEncodingError,
    ),
    (
        ErrorCode::IndexAlreadyExists,
        WireErrorCode::IndexAlreadyExists,
    ),
    (ErrorCode::IndexNotFound, WireErrorCode::IndexNotFound),
    (ErrorCode::IndexJobNotFound, WireErrorCode::IndexJobNotFound),
    (ErrorCode::InternalError, WireErrorCode::InternalError),
    (
        ErrorCode::ResponseBufferOverflow,
        WireErrorCode::ResponseBufferOverflow,
    ),
    (ErrorCode::SchedulerStopped, WireErrorCode::SchedulerStopped),
    (
        ErrorCode::StorageUnavailable,
        WireErrorCode::StorageUnavailable,
    ),
    (ErrorCode::NotPermitted, WireErrorCode::NotPermitted),
    (ErrorCode::OutcomeUnknown, WireErrorCode::OutcomeUnknown),
];

/// A PROFILE partial plan: uniformly profiled, canonical `time_coarse`.
fn profiled_plan() -> impl Strategy<Value = PublicPlanDocument> {
    vec(plan_node(true), 1..3).prop_map(|segments| PublicPlanDocument { segments })
}

/// `http.rs:1540-1558` `error_response`: `convert_failure`, then `to_json`.
fn http_failure(failure: &StatementFailure) -> ConsumerFailure {
    let json = to_json(&convert_failure(failure)).expect("JSON encodes");
    consume_json_failure(decode_error_response(json.as_bytes()).expect("JSON decodes"))
        .expect("folds")
}

/// `grpc.rs:238-241` lowers the plan with `WirePlanDocument::from`; `grpc.rs:198-214` `status_for`
/// builds and encodes the detail.
fn grpc_failure(code: ErrorCode, plan: Option<&PublicPlanDocument>) -> ConsumerFailure {
    let plan = plan.cloned().map(WirePlanDocument::from);
    let detail = proto::ErrorDetail {
        format_version: WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(code))),
        message: code.public_message().to_owned(),
        partial_plan: plan
            .as_ref()
            .and_then(|plan| proto::wire_plan_document_to_proto_checked(plan).ok()),
    };
    let bytes = proto::encode_error_detail(&detail);
    consume_proto_failure(&proto::ErrorDetail::decode(bytes.as_slice()).expect("protobuf decodes"))
        .expect("folds")
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 32,
        rng_seed: RngSeed::Fixed(0x5eed_005b),
        ..ProptestConfig::default()
    })]

    #[test]
    fn wire_error_code_parity_http_grpc(plan in profiled_plan()) {
        for (core, wire) in ALL_CODE_PAIRS {
            for partial_plan in [None, Some(&plan)] {
                let expected = ConsumerFailure {
                    code: wire,
                    message: core.public_message().to_owned(),
                    partial_plan: partial_plan.map(|plan| WirePlanDocument {
                        segments: plan.segments.iter().map(expect_plan_node).collect(),
                    }),
                };
                let failure = StatementFailure {
                    code: core,
                    partial_plan: partial_plan.cloned(),
                };
                for (transport, folded) in [
                    ("HTTP", http_failure(&failure)),
                    ("gRPC", grpc_failure(core, partial_plan)),
                ] {
                    prop_assert_eq!(&folded, &expected, "{} {:?}", transport, core);
                    prop_assert_eq!(ErrorCode::from(folded.code), core, "{} lower code", transport);
                }
            }
        }
    }
}

/// The row of `ALL_CODE_PAIRS` holding each code. Wildcard-free, so a new core or wire code does
/// not compile until it is given a row here, and `every_code_has_its_row` then needs that row.
fn core_row(code: ErrorCode) -> usize {
    match code {
        ErrorCode::SyntaxError => 0,
        ErrorCode::UnsupportedStatement => 1,
        ErrorCode::UnsupportedVersion => 2,
        ErrorCode::ResourceLimit => 3,
        ErrorCode::UndefinedVariable => 4,
        ErrorCode::UnknownFunction => 5,
        ErrorCode::InvalidQuery => 6,
        ErrorCode::UnknownParameter => 7,
        ErrorCode::InvalidArgument => 8,
        ErrorCode::TypeError => 9,
        ErrorCode::DdlRequiresAutoCommit => 10,
        ErrorCode::RequestTooLarge => 11,
        ErrorCode::WriteTooLarge => 12,
        ErrorCode::ArithmeticOverflow => 13,
        ErrorCode::CapacityError => 14,
        ErrorCode::Cancelled => 15,
        ErrorCode::DeadlineExceeded => 16,
        ErrorCode::Busy => 17,
        ErrorCode::DatabaseBusy => 18,
        ErrorCode::SchedulerAlreadyRunning => 19,
        ErrorCode::SchedulerPanicked => 20,
        ErrorCode::AlreadyServing => 21,
        ErrorCode::InvalidConfiguration => 22,
        ErrorCode::UnsupportedFile => 23,
        ErrorCode::MigrationRequired => 24,
        ErrorCode::IoError => 25,
        ErrorCode::CodecError => 26,
        ErrorCode::Corruption => 27,
        ErrorCode::NodeNotFound => 28,
        ErrorCode::EdgeNotFound => 29,
        ErrorCode::MissingEndpoint => 30,
        ErrorCode::NodeHasEdges => 31,
        ErrorCode::IndexEncodingError => 32,
        ErrorCode::IndexAlreadyExists => 33,
        ErrorCode::IndexNotFound => 34,
        ErrorCode::IndexJobNotFound => 35,
        ErrorCode::InternalError => 36,
        ErrorCode::ResponseBufferOverflow => 37,
        ErrorCode::SchedulerStopped => 38,
        ErrorCode::StorageUnavailable => 39,
        ErrorCode::NotPermitted => 40,
        ErrorCode::OutcomeUnknown => 41,
    }
}

fn wire_row(code: WireErrorCode) -> usize {
    match code {
        WireErrorCode::SyntaxError => 0,
        WireErrorCode::UnsupportedStatement => 1,
        WireErrorCode::UnsupportedVersion => 2,
        WireErrorCode::ResourceLimit => 3,
        WireErrorCode::UndefinedVariable => 4,
        WireErrorCode::UnknownFunction => 5,
        WireErrorCode::InvalidQuery => 6,
        WireErrorCode::UnknownParameter => 7,
        WireErrorCode::InvalidArgument => 8,
        WireErrorCode::TypeError => 9,
        WireErrorCode::DdlRequiresAutoCommit => 10,
        WireErrorCode::RequestTooLarge => 11,
        WireErrorCode::WriteTooLarge => 12,
        WireErrorCode::ArithmeticOverflow => 13,
        WireErrorCode::CapacityError => 14,
        WireErrorCode::Cancelled => 15,
        WireErrorCode::DeadlineExceeded => 16,
        WireErrorCode::Busy => 17,
        WireErrorCode::DatabaseBusy => 18,
        WireErrorCode::SchedulerAlreadyRunning => 19,
        WireErrorCode::SchedulerPanicked => 20,
        WireErrorCode::AlreadyServing => 21,
        WireErrorCode::InvalidConfiguration => 22,
        WireErrorCode::UnsupportedFile => 23,
        WireErrorCode::MigrationRequired => 24,
        WireErrorCode::IoError => 25,
        WireErrorCode::CodecError => 26,
        WireErrorCode::Corruption => 27,
        WireErrorCode::NodeNotFound => 28,
        WireErrorCode::EdgeNotFound => 29,
        WireErrorCode::MissingEndpoint => 30,
        WireErrorCode::NodeHasEdges => 31,
        WireErrorCode::IndexEncodingError => 32,
        WireErrorCode::IndexAlreadyExists => 33,
        WireErrorCode::IndexNotFound => 34,
        WireErrorCode::IndexJobNotFound => 35,
        WireErrorCode::InternalError => 36,
        WireErrorCode::ResponseBufferOverflow => 37,
        WireErrorCode::SchedulerStopped => 38,
        WireErrorCode::StorageUnavailable => 39,
        WireErrorCode::NotPermitted => 40,
        WireErrorCode::OutcomeUnknown => 41,
    }
}

#[test]
fn every_code_has_its_row() {
    for (row, (core, wire)) in ALL_CODE_PAIRS.into_iter().enumerate() {
        assert_eq!((core_row(core), wire_row(wire)), (row, row), "{core:?}");
    }
}

#[test]
fn all_code_pairs_are_distinct() {
    let cores: BTreeSet<String> = ALL_CODE_PAIRS
        .iter()
        .map(|(c, _)| format!("{c:?}"))
        .collect();
    let wires: BTreeSet<String> = ALL_CODE_PAIRS
        .iter()
        .map(|(_, w)| format!("{w:?}"))
        .collect();
    assert_eq!(cores.len(), ALL_CODE_PAIRS.len(), "a core code repeats");
    assert_eq!(wires.len(), ALL_CODE_PAIRS.len(), "a wire code repeats");
}
