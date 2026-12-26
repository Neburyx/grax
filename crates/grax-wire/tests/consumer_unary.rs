//! W5 criterion 2c: a lone unary `RowBatch` (`WriteResult`, `DdlResult`, `Plan`, `Committed`) folds
//! through `consume_proto_run` with the buffered rules of 2a.

use grax_wire::WIRE_VERSION;
use std::collections::BTreeMap;

use grax_core::{DatabaseId, EdgeId, NodeId};
use grax_wire::proto::{self, row_batch::Body as Frame};
use grax_wire::{
    consume_json_response, consume_proto_run, ConsumerError, ConsumerOutcome, ReadOutcome,
    WireCell, WireError, WireIndexJobState, WireNode, WirePath, WirePlanDocument, WirePlanNode,
    WirePlanProfile, WireQueryHandle, WireResponse, WireResponseBody, WireStats, WireVersion,
    MAX_NESTING_DEPTH,
};
use prost::Message;

/// `plan.rs` `NON_CANONICAL_TIME_COARSE` (crate-private).
const NON_CANONICAL: &str = "time_coarse is not a canonical u128 decimal string";

const STATES: [(proto::IndexJobState, WireIndexJobState); 6] = [
    (proto::IndexJobState::Building, WireIndexJobState::Building),
    (proto::IndexJobState::Online, WireIndexJobState::Online),
    (proto::IndexJobState::Failed, WireIndexJobState::Failed),
    (
        proto::IndexJobState::Cancelled,
        WireIndexJobState::Cancelled,
    ),
    (proto::IndexJobState::Dropping, WireIndexJobState::Dropping),
    (proto::IndexJobState::Removed, WireIndexJobState::Removed),
];

fn query_handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes([9; 16])
}

/// `grpc.rs:877-884`.
fn attach_query_handle(batch: &mut proto::RowBatch, query_handle: &WireQueryHandle) {
    let handle = proto::wire_query_handle_to_proto(query_handle);
    if let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body.as_mut() {
        terminal.handle = Some(handle);
    } else {
        batch.handle = Some(handle);
    }
}

/// `grpc.rs:846-848`: the checked terminal batch with the handle attached, then through bytes.
fn unary(body: &WireResponseBody) -> proto::RowBatch {
    let mut batch = proto::wire_body_to_terminal_row_batch_checked(body).expect("checked body");
    attach_query_handle(&mut batch, &query_handle());
    proto::RowBatch::decode(batch.encode_to_vec().as_slice()).expect("decodes")
}

/// An unchecked frame, for bodies the checked encoder refuses; no handle.
fn raw(body: &WireResponseBody) -> proto::RowBatch {
    proto::wire_body_to_terminal_row_batch(body)
}

fn fold(batch: proto::RowBatch) -> Result<ReadOutcome, ConsumerError> {
    consume_proto_run(&[batch])
}

fn outcome(outcome: ConsumerOutcome, handle: Option<WireQueryHandle>) -> ReadOutcome {
    ReadOutcome::Outcome {
        outcome,
        reason: None,
        handle,
        effective_deadline: None,
    }
}

fn names(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("c{i}")).collect()
}

fn write(width: usize, rows: Vec<Vec<WireCell>>, rows_returned: u64) -> WireResponseBody {
    WireResponseBody::Write {
        columns: names(width),
        rows,
        stats: WireStats { rows_returned },
    }
}

fn sample_rows() -> Vec<Vec<WireCell>> {
    let node = WireNode {
        db: DatabaseId(1),
        id: NodeId(4),
        labels: vec!["Person".to_owned()],
        props: BTreeMap::from([("age".to_owned(), WireCell::Int(41))]),
    };
    vec![
        vec![
            WireCell::Int(1),
            WireCell::Str("a".to_owned()),
            WireCell::Null,
        ],
        vec![
            WireCell::Float(-2.5),
            WireCell::List(vec![WireCell::Bool(true), WireCell::Bytes(vec![0, 255])]),
            WireCell::Node(node),
        ],
    ]
}

fn plan_node(id: u64, time_coarse: Option<&str>, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        id,
        name: format!("Op{id}"),
        args: vec![],
        children,
        profile: time_coarse.map(|time_coarse| WirePlanProfile {
            rows: 1,
            work: 2,
            time_coarse: time_coarse.to_owned(),
        }),
    }
}

fn plan(segments: Vec<WirePlanNode>) -> WireResponseBody {
    WireResponseBody::Plan {
        plan: WirePlanDocument { segments },
    }
}

fn ddl(state: WireIndexJobState) -> WireResponseBody {
    WireResponseBody::Ddl {
        job_id: 7,
        index_id: 8,
        generation: 9,
        state,
    }
}

fn ddl_frame(state: i32) -> proto::RowBatch {
    let mut batch = unary(&ddl(WireIndexJobState::Online));
    let Some(Frame::DdlResult(result)) = batch.body.as_mut() else {
        panic!("a DdlResult frame");
    };
    result.state = state;
    batch
}

fn bad_handle() -> Option<proto::QueryHandle> {
    Some(proto::QueryHandle {
        value: "not a handle".to_owned(),
    })
}

fn bad_path() -> WireCell {
    WireCell::Path(WirePath {
        db: DatabaseId(1),
        nodes: vec![NodeId(1)],
        edges: vec![EdgeId(1)],
    })
}

#[test]
fn every_unary_body_folds_as_consume_json_response_folds_it() {
    let bodies = [
        write(3, sample_rows(), 2),
        ddl(WireIndexJobState::Building),
        plan(vec![plan_node(0, None, vec![plan_node(1, None, vec![])])]),
        plan(vec![
            plan_node(0, Some("294750"), vec![plan_node(1, Some("458"), vec![])]),
            plan_node(2, Some("0"), vec![]),
        ]),
        plan(vec![]),
        WireResponseBody::Committed,
    ];
    for body in bodies {
        let buffered = consume_json_response(WireResponse {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: body.clone(),
        })
        .expect("a well-formed buffered body");
        assert_eq!(
            fold(unary(&body)),
            Ok(outcome(buffered, Some(query_handle()))),
            "{body:?}"
        );
    }

    // F2 (U-46): protobuf has no unary `Rows`, so a read's buffered rows fold to `Write`.
    let rows = WireResponseBody::Rows {
        columns: names(3),
        rows: sample_rows(),
        stats: WireStats { rows_returned: 2 },
    };
    assert_eq!(
        fold(unary(&rows)),
        Ok(outcome(
            ConsumerOutcome::Write {
                columns: names(3),
                rows: sample_rows(),
                rows_returned: 2,
            },
            Some(query_handle())
        ))
    );
}

#[test]
fn the_unary_handle_is_the_outer_row_batch_handle() {
    // Absent: grpc.rs's `committed_row_batch()` before a handle is attached.
    assert_eq!(
        fold(raw(&WireResponseBody::Committed)),
        Ok(outcome(ConsumerOutcome::Committed, None))
    );
    let other = WireQueryHandle::from_bytes([1; 16]);
    let mut batch = raw(&ddl(WireIndexJobState::Failed));
    attach_query_handle(&mut batch, &other);
    assert_eq!(
        fold(batch),
        Ok(outcome(
            ConsumerOutcome::Ddl {
                job_id: 7,
                index_id: 8,
                generation: 9,
                state: WireIndexJobState::Failed,
            },
            Some(other)
        ))
    );
}

#[test]
fn unary_frame_checks_run_body_then_version_then_handle_then_content() {
    let bodyless = proto::RowBatch {
        format_version: 1,
        handle: bad_handle(),
        body: None,
    };
    assert_eq!(
        fold(bodyless),
        Err(ConsumerError::InvalidPayload(WireError::InvalidEnvelope))
    );

    // Content faults: a width mismatch, and an unknown DDL state.
    let bad_contents = [
        (
            raw(&write(2, vec![vec![]], 1)),
            ConsumerError::RowWidthMismatch {
                row: 0,
                expected: 2,
                actual: 0,
            },
        ),
        (
            ddl_frame(0),
            ConsumerError::InvalidPayload(WireError::UnknownEnum),
        ),
    ];
    for (content, fault) in bad_contents {
        for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
            let frame = proto::RowBatch {
                format_version: version,
                handle: bad_handle(),
                ..content.clone()
            };
            assert_eq!(fold(frame), Err(ConsumerError::UnsupportedVersion));
        }
        let frame = proto::RowBatch {
            handle: bad_handle(),
            ..content.clone()
        };
        assert_eq!(
            fold(frame),
            Err(ConsumerError::InvalidPayload(WireError::InvalidQueryHandle))
        );
        assert_eq!(fold(content), Err(fault));
    }
}

#[test]
fn write_results_follow_the_buffered_table_rules() {
    let int = |n| vec![WireCell::Int(n)];
    assert_eq!(
        fold(unary(&write(1, vec![int(1), vec![], int(3)], 3))),
        Err(ConsumerError::RowWidthMismatch {
            row: 1,
            expected: 1,
            actual: 0,
        })
    );
    // remote_backend.rs:4077-4089: a declared count the rows disagree with.
    assert_eq!(
        fold(unary(&write(1, vec![int(1)], 5))),
        Err(ConsumerError::RowCountMismatch {
            declared: 5,
            actual: 1,
        })
    );
    // Width before count.
    assert_eq!(
        fold(unary(&write(1, vec![int(1), vec![]], 5))),
        Err(ConsumerError::RowWidthMismatch {
            row: 1,
            expected: 1,
            actual: 0,
        })
    );
    // Cells (protobuf rules, through `row_to_wire_cells`) before width and count.
    let deep = (0..=MAX_NESTING_DEPTH).fold(WireCell::Int(0), |cell, _| WireCell::List(vec![cell]));
    assert_eq!(
        fold(raw(&write(1, vec![vec![], vec![deep]], 5))),
        Err(ConsumerError::InvalidPayload(WireError::NestingTooDeep))
    );
    assert_eq!(
        fold(raw(&write(1, vec![vec![], vec![bad_path()]], 5))),
        Err(ConsumerError::InvalidPayload(WireError::InvalidEntity))
    );
    let missing_kind = proto::RowBatch {
        format_version: WireVersion::CURRENT.0,
        handle: None,
        body: Some(Frame::WriteResult(proto::WriteResult {
            columns: names(1),
            rows: vec![
                proto::Row { values: vec![] },
                proto::Row {
                    values: vec![proto::Value { kind: None }],
                },
            ],
            rows_returned: 5,
        })),
    };
    assert_eq!(
        fold(missing_kind),
        Err(ConsumerError::InvalidPayload(WireError::InvalidEnvelope))
    );
    // An empty table folds.
    assert_eq!(
        fold(unary(&write(2, vec![], 0))),
        Ok(outcome(
            ConsumerOutcome::Write {
                columns: names(2),
                rows: vec![],
                rows_returned: 0,
            },
            Some(query_handle())
        ))
    );
}

#[test]
fn plan_frames_follow_the_plan_rules() {
    let mixed = vec![plan_node(0, Some("1"), vec![plan_node(1, None, vec![])])];
    assert_eq!(
        fold(unary(&plan(mixed))),
        Err(ConsumerError::MixedPlanProfiles)
    );
    // No mixed-wins on protobuf: the conversion rejects the duration before uniformity.
    let mixed_and_non_canonical = vec![plan_node(0, Some("+1"), vec![plan_node(1, None, vec![])])];
    assert_eq!(
        fold(raw(&plan(mixed_and_non_canonical))),
        Err(ConsumerError::InvalidPayload(WireError::Codec(
            NON_CANONICAL.to_owned()
        )))
    );
    let deep = (0..=MAX_NESTING_DEPTH as u64 + 1)
        .rev()
        .fold(None, |child, id| {
            Some(plan_node(id, None, child.into_iter().collect()))
        });
    assert_eq!(
        fold(raw(&plan(deep.into_iter().collect()))),
        Err(ConsumerError::InvalidPayload(WireError::NestingTooDeep))
    );
}

#[test]
fn ddl_states_map_and_unspecified_or_unknown_is_rejected() {
    for (state, wire) in STATES {
        assert_eq!(
            fold(ddl_frame(state as i32)),
            Ok(outcome(
                ConsumerOutcome::Ddl {
                    job_id: 7,
                    index_id: 8,
                    generation: 9,
                    state: wire,
                },
                Some(query_handle())
            ))
        );
    }
    for state in [proto::IndexJobState::Unspecified as i32, 99, -1] {
        assert_eq!(
            fold(ddl_frame(state)),
            Err(ConsumerError::InvalidPayload(WireError::UnknownEnum))
        );
    }
}

#[test]
fn a_unary_frame_alongside_any_other_frame_is_unexpected() {
    let committed = unary(&WireResponseBody::Committed);
    let header = proto::RowBatch {
        format_version: WireVersion::CURRENT.0,
        handle: None,
        body: Some(Frame::Header(proto::RunHeader { columns: names(1) })),
    };
    let bodyless = proto::RowBatch {
        body: None,
        ..header.clone()
    };
    // A unary frame whose own checks would fail: alongside another frame its role is reported.
    let faulty = proto::RowBatch {
        format_version: 1,
        handle: bad_handle(),
        ..ddl_frame(0)
    };
    let unexpected = Err(ConsumerError::UnexpectedRowBatch);
    for streams in [
        vec![committed.clone(), committed.clone()],
        vec![committed.clone(), header.clone()],
        vec![committed.clone(), bodyless.clone()],
        vec![header.clone(), committed.clone()],
        vec![faulty.clone(), header.clone()],
        vec![header.clone(), faulty],
    ] {
        assert_eq!(consume_proto_run(&streams), unexpected);
    }
    // Stream order still holds: a body-less first frame is reported before the unary one.
    assert_eq!(
        consume_proto_run(&[bodyless, committed]),
        Err(ConsumerError::InvalidPayload(WireError::InvalidEnvelope))
    );
}

#[test]
fn the_committed_fallback_folds_to_committed() {
    // grpc.rs:428-431 and :854-875: the commit-truth fallback with the handle attached.
    let mut committed = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed);
    attach_query_handle(&mut committed, &query_handle());
    let bytes = committed.encode_to_vec();
    let decoded = proto::RowBatch::decode(bytes.as_slice()).expect("decodes");
    assert_eq!(
        fold(decoded),
        Ok(outcome(ConsumerOutcome::Committed, Some(query_handle())))
    );
}
