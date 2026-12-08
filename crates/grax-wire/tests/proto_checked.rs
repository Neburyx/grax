//! Criterion 3 (division `plan/restore/stories/W4-division.md` W4-7): the checked and bounded
//! response-direction helpers of `grax_wire::proto`, including the response side of the accepted
//! U-44 gap (owner, 2026-12-07: "Keep 64, log for later") and the F4 committed-batch floor.

use std::collections::BTreeMap;

use grax_core::{DatabaseId, EdgeId, ErrorCode as CoreCode, NodeId};
use grax_wire::proto::{self, row_batch};
use grax_wire::{
    WireCapabilityAdvertisement, WireCell, WireError, WireErrorCode, WireHealthResponse,
    WireIndexJobState, WirePath, WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile,
    WireQueryHandle, WireResponseBody, WireSchemaResponse, WireServiceState, WireStats,
    WireVersion, MAX_NESTING_DEPTH, MAX_VALUE_BYTES, WIRE_VERSION,
};
use proptest::prelude::*;
use prost::Message;

/// The measured U-44 bounds, copied from `tests/proto_values.rs` (W4-4,
/// `protobuf_decodable_depth_is_measured`): the deepest list and map cells that still decode inside
/// a `RowBatch`.
const PROTOBUF_DECODABLE_LIST_DEPTH: usize = 48;
const PROTOBUF_DECODABLE_MAP_DEPTH: usize = 32;

fn nested_list(depth: usize, leaf: WireCell) -> WireCell {
    (0..depth).fold(leaf, |cell, _| WireCell::List(vec![cell]))
}

fn nested_map(depth: usize, leaf: WireCell) -> WireCell {
    (0..depth).fold(leaf, |cell, _| {
        WireCell::Map(BTreeMap::from([("k".to_owned(), cell)]))
    })
}

/// A bytes cell whose protobuf `Value` encodes to exactly `len` bytes.
fn bytes_encoding_to(len: usize) -> WireCell {
    let probe = len - 16;
    let overhead =
        proto::wire_cell_to_value(&WireCell::Bytes(vec![0; probe])).encoded_len() - probe;
    let cell = WireCell::Bytes(vec![0xab; len - overhead]);
    assert_eq!(proto::wire_cell_to_value(&cell).encoded_len(), len);
    cell
}

fn bad_path() -> WireCell {
    WireCell::Path(WirePath {
        db: DatabaseId(1),
        nodes: vec![NodeId(1)],
        edges: vec![EdgeId(1)],
    })
}

/// A single-path wire plan whose deepest node is at `depth`.
fn plan_chain(depth: usize) -> WirePlanDocument {
    let leaf = WirePlanNode {
        id: depth as u64,
        name: "Leaf".to_owned(),
        args: vec![],
        children: vec![],
        profile: None,
    };
    let root = (0..depth).rev().fold(leaf, |child, id| WirePlanNode {
        id: id as u64,
        name: "Inner".to_owned(),
        args: vec![],
        children: vec![child],
        profile: None,
    });
    WirePlanDocument {
        segments: vec![root],
    }
}

fn rows_batch(cell: WireCell) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(row_batch::Body::Rows(proto::Rows {
            rows: vec![proto::Row {
                values: vec![proto::wire_cell_to_checked_value(&cell).expect("checked")],
            }],
        })),
    }
}

fn tabular(write: bool, cells: Vec<WireCell>) -> WireResponseBody {
    let columns = (0..cells.len()).map(|i| format!("c{i}")).collect();
    let rows = vec![cells];
    let stats = WireStats { rows_returned: 1 };
    if write {
        WireResponseBody::Write {
            columns,
            rows,
            stats,
        }
    } else {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        }
    }
}

#[test]
fn checked_value_validates_before_measuring() {
    let oversized = bytes_encoding_to(MAX_VALUE_BYTES + 64);
    assert_eq!(
        proto::wire_cell_to_checked_value(&oversized),
        Err(WireError::ResponseBufferOverflow)
    );
    // Depth and path arity win over size.
    assert_eq!(
        proto::wire_cell_to_checked_value(&nested_list(MAX_NESTING_DEPTH + 1, oversized.clone())),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(
        proto::wire_cell_to_checked_value(&nested_map(MAX_NESTING_DEPTH + 1, WireCell::Null)),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(
        proto::wire_cell_to_checked_value(&WireCell::List(vec![bad_path(), oversized])),
        Err(WireError::InvalidEntity)
    );
}

#[test]
fn checked_value_enforces_the_protobuf_size_cap() {
    let at_limit = bytes_encoding_to(MAX_VALUE_BYTES);
    // grpc.rs:465-470.
    let value = proto::wire_cell_to_checked_value(&at_limit).expect("exactly at the cap");
    assert_eq!(value, proto::wire_cell_to_value(&at_limit));
    // Raw bytes count unexpanded: JSON's base64 makes the same cell too large there.
    assert_eq!(
        at_limit.validate_response_size(usize::MAX),
        Err(WireError::ResponseBufferOverflow)
    );
    assert_eq!(
        proto::wire_cell_to_checked_value(&bytes_encoding_to(MAX_VALUE_BYTES + 1)),
        Err(WireError::ResponseBufferOverflow)
    );
    assert_eq!(
        WireError::ResponseBufferOverflow.code(),
        CoreCode::ResponseBufferOverflow
    );
}

/// Characterization of the accepted U-44 gap (owner, 2026-12-07: "Keep 64, log for later"): the
/// checked converter enforces the spec's 64, so a cell past the protobuf decodable bound is
/// accepted although no standard client can decode its `RowBatch`. Flips if the U-44 post-S
/// follow-up sets a protobuf-specific bound.
#[test]
fn checked_value_accepts_cells_past_the_decodable_bound() {
    let decodable = [
        nested_list(PROTOBUF_DECODABLE_LIST_DEPTH, WireCell::Null),
        nested_map(PROTOBUF_DECODABLE_MAP_DEPTH, WireCell::Null),
    ];
    for cell in &decodable {
        let bytes = rows_batch(cell.clone()).encode_to_vec();
        assert!(proto::RowBatch::decode(bytes.as_slice()).is_ok());
    }
    let past_the_bound = [
        nested_list(PROTOBUF_DECODABLE_LIST_DEPTH + 1, WireCell::Null),
        nested_map(PROTOBUF_DECODABLE_MAP_DEPTH + 1, WireCell::Null),
    ];
    for cell in &past_the_bound {
        assert!(proto::wire_cell_to_checked_value(cell).is_ok());
        let bytes = rows_batch(cell.clone()).encode_to_vec();
        assert!(
            proto::RowBatch::decode(bytes.as_slice()).is_err(),
            "the accepted gap: valid under 64, undecodable protobuf"
        );
    }
    for cell in [
        nested_list(MAX_NESTING_DEPTH, WireCell::Null),
        nested_map(MAX_NESTING_DEPTH, WireCell::Null),
    ] {
        assert!(proto::wire_cell_to_checked_value(&cell).is_ok());
    }
}

#[test]
fn encoded_len_helpers_equal_prost() {
    let plan = WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 1,
            name: "Root".to_owned(),
            args: vec![WirePlanArg {
                name: "a".to_owned(),
                value: "b".to_owned(),
            }],
            children: vec![],
            profile: Some(WirePlanProfile {
                rows: 1,
                work: 2,
                time_coarse: "3".to_owned(),
            }),
        }],
    };
    let bodies = [
        tabular(
            false,
            vec![WireCell::Int(-1), WireCell::Str("é".to_owned())],
        ),
        tabular(true, vec![WireCell::Bytes(vec![0; 300])]),
        WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: WireIndexJobState::Online,
        },
        WireResponseBody::Plan { plan },
        WireResponseBody::Committed,
    ];
    for body in &bodies {
        let batch = proto::wire_body_to_terminal_row_batch(body);
        // grpc.rs:442, :849.
        assert_eq!(proto::row_batch_encoded_len(&batch), batch.encoded_len());
        assert_eq!(
            proto::row_batch_encoded_len(&batch),
            batch.encode_to_vec().len()
        );
    }

    // grpc.rs:1531, :1567; capabilities.rs:243.
    let schema = proto::wire_schema_to_proto(&WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: vec!["Person".to_owned()],
        relationship_types: vec![],
        property_keys: vec!["name".to_owned()],
    });
    let health = proto::wire_health_to_proto(&WireHealthResponse {
        format_version: WireVersion::CURRENT,
        state: WireServiceState::Running,
        active_reads: u64::MAX,
        active_writes: 0,
        read_queue_depth: 1,
        reserved_bytes: 2,
        scheduler_id: 3,
        config_fingerprint: 4,
        capabilities: WireCapabilityAdvertisement::default(),
    });
    let advertisement =
        proto::wire_capability_advertisement_to_proto(&WireCapabilityAdvertisement::default());
    assert_eq!(
        proto::message_encoded_len(&schema),
        schema.encode_to_vec().len()
    );
    assert_eq!(
        proto::message_encoded_len(&health),
        health.encode_to_vec().len()
    );
    assert_eq!(
        proto::message_encoded_len(&advertisement),
        advertisement.encode_to_vec().len()
    );
}

fn scalar_cell() -> impl Strategy<Value = WireCell> {
    prop_oneof![
        Just(WireCell::Null),
        any::<bool>().prop_map(WireCell::Bool),
        any::<i64>().prop_map(WireCell::Int),
        any::<f64>().prop_map(WireCell::Float),
        ".{0,40}".prop_map(WireCell::Str),
        proptest::collection::vec(any::<u8>(), 0..200).prop_map(WireCell::Bytes),
    ]
}

proptest! {
    #[test]
    fn row_batch_encoded_len_matches_the_encoding(
        rows in proptest::collection::vec(proptest::collection::vec(scalar_cell(), 0..6), 0..20),
        rows_returned in any::<u64>(),
        with_handle in any::<bool>(),
    ) {
        let width = rows.first().map_or(0, Vec::len);
        let body = WireResponseBody::Write {
            columns: (0..width).map(|i| format!("c{i}")).collect(),
            rows,
            stats: WireStats { rows_returned },
        };
        let mut batch = proto::wire_body_to_terminal_row_batch_checked(&body).expect("scalars");
        if with_handle {
            batch.handle = Some(proto::wire_query_handle_to_proto(&WireQueryHandle::from_bytes(
                [7; 16],
            )));
        }
        prop_assert_eq!(proto::row_batch_encoded_len(&batch), batch.encode_to_vec().len());
        prop_assert_eq!(proto::message_encoded_len(&batch), batch.encoded_len());
    }
}

#[test]
fn committed_row_batch_length_includes_the_echoed_handle() {
    let floor = proto::committed_row_batch_encoded_len();
    for bytes in [[0; 16], [0xff; 16], std::array::from_fn(|i| i as u8)] {
        // grpc.rs:430, :877-884: the fallback batch with the handle attached to `RowBatch.handle`.
        let mut committed = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed);
        committed.handle = Some(proto::wire_query_handle_to_proto(
            &WireQueryHandle::from_bytes(bytes),
        ));
        assert_eq!(proto::row_batch_encoded_len(&committed), floor);
        assert_eq!(committed.encode_to_vec().len(), floor);
    }
    // version (2) + handle (2 + 2 + 22) + empty `Committed` arm (2), by hand count (F4).
    assert_eq!(floor, 30);
    let bare = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed);
    assert!(proto::row_batch_encoded_len(&bare) < floor);
}

#[test]
fn checked_plan_and_body_refuse_over_depth_input() {
    let too_deep = plan_chain(MAX_NESTING_DEPTH + 1);
    assert_eq!(
        proto::wire_plan_document_to_proto_checked(&too_deep),
        Err(WireError::NestingTooDeep)
    );
    // grpc.rs:212: an over-deep partial plan is dropped.
    let partial: Option<&WirePlanDocument> = Some(&too_deep);
    assert_eq!(
        partial.and_then(|plan| proto::wire_plan_document_to_proto_checked(plan).ok()),
        None
    );
    // p6 review F1: through the checked body converter.
    assert_eq!(
        proto::wire_body_to_terminal_row_batch_checked(&WireResponseBody::Plan { plan: too_deep }),
        Err(WireError::NestingTooDeep)
    );

    let deepest = plan_chain(MAX_NESTING_DEPTH);
    let body = WireResponseBody::Plan {
        plan: deepest.clone(),
    };
    assert_eq!(
        proto::wire_body_to_terminal_row_batch_checked(&body),
        Ok(proto::wire_body_to_terminal_row_batch(&body))
    );
    let checked = proto::wire_plan_document_to_proto_checked(&deepest).expect("depth 64");
    assert_eq!(proto::plan_document_to_wire(&checked), Ok(deepest));
}

#[test]
fn checked_body_rejects_bad_cells_and_matches_unchecked_on_valid_input() {
    for write in [false, true] {
        let cases = [
            (
                nested_list(MAX_NESTING_DEPTH + 1, WireCell::Null),
                WireError::NestingTooDeep,
            ),
            (bad_path(), WireError::InvalidEntity),
            (
                bytes_encoding_to(MAX_VALUE_BYTES + 1),
                WireError::ResponseBufferOverflow,
            ),
        ];
        for (bad, error) in cases {
            let body = tabular(write, vec![WireCell::Int(1), bad]);
            // grpc.rs:846-870: `Err(cell_error)` → `cell_error.code()`.
            let result = proto::wire_body_to_terminal_row_batch_checked(&body);
            assert_eq!(result, Err(error), "write: {write}");
        }
        let valid = tabular(
            write,
            vec![
                nested_list(MAX_NESTING_DEPTH, WireCell::Int(1)),
                bytes_encoding_to(MAX_VALUE_BYTES),
            ],
        );
        assert_eq!(
            proto::wire_body_to_terminal_row_batch_checked(&valid),
            Ok(proto::wire_body_to_terminal_row_batch(&valid))
        );
    }
    for body in [
        WireResponseBody::Ddl {
            job_id: 0,
            index_id: 0,
            generation: 0,
            state: WireIndexJobState::Building,
        },
        WireResponseBody::Committed,
    ] {
        let checked = proto::wire_body_to_terminal_row_batch_checked(&body).expect("always Ok");
        assert!(checked.body.is_some(), "a body is always emitted");
        assert_eq!(checked, proto::wire_body_to_terminal_row_batch(&body));
    }
}

#[test]
fn error_detail_round_trips_with_and_without_a_partial_plan() {
    let plan = plan_chain(2);
    for partial_plan in [
        None,
        Some(proto::wire_plan_document_to_proto_checked(&plan).expect("shallow plan")),
    ] {
        // grpc.rs:204-214.
        let detail = proto::ErrorDetail {
            format_version: WIRE_VERSION.0,
            code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(
                CoreCode::ResourceLimit,
            ))),
            message: CoreCode::ResourceLimit.public_message().to_owned(),
            partial_plan,
        };
        let bytes = proto::encode_error_detail(&detail);
        assert_eq!(bytes, detail.encode_to_vec());
        let decoded = <proto::ErrorDetail as Message>::decode(bytes.as_slice()).expect("decode");
        assert_eq!(decoded, detail);
        if let Some(partial) = &decoded.partial_plan {
            assert_eq!(proto::plan_document_to_wire(partial), Ok(plan.clone()));
        }
    }
}
