//! Criterion 2e (story W4-9): every consumer call shape and member use of `grax_wire::proto`. All
//! consumers are in grax-server (`src/`, `tests/`, `benches/phase5_protocol/`); grax-cli, graxbench
//! and grax-testkit use none (F7).
//!
//! Each block cites the grax-server line it mirrors (`src/phase5_gate.rs` and
//! `tests/phase5_gate.rs` are distinct files). A missing member, field, variant, derive or
//! signature is a compile error here, before the consumers themselves can build. Behaviour is
//! proven by the `proto_*` binaries; the assertions here only keep each shape exercised.

use std::collections::BTreeMap;
use std::path::PathBuf;

use grax_core::ErrorCode;
use grax_wire::proto;
use grax_wire::{
    convert_wire_params, to_json, WireCancelRequest, WireCancelResponse,
    WireCapabilityAdvertisement, WireCell, WireControlMetadata, WireEffectiveDeadline, WireError,
    WireErrorCode, WireExecutionMode, WireHealthResponse, WireIndexJobState, WireMemoryPressure,
    WirePlanDocument, WirePlanNode, WireQueryHandle, WireReadiness, WireResponseBody,
    WireSchemaResponse, WireServiceState, WireStats, WireStorageHealth, WireStorageHealthState,
    WireTerminalBody, WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion,
    WIRE_VERSION,
};
use prost::bytes::Bytes;
use prost::Message;

fn next_query_handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes([7; 16])
}

/// `tests/phase5_gate.rs:265-269`.
fn next_proto_query_handle() -> Option<grax_wire::proto::QueryHandle> {
    Some(grax_wire::proto::wire_query_handle_to_proto(
        &next_query_handle(),
    ))
}

fn plan(depth: usize) -> WirePlanDocument {
    let leaf = WirePlanNode {
        id: 0,
        name: "Leaf".to_owned(),
        args: vec![],
        children: vec![],
        profile: None,
    };
    let root = (0..depth).fold(leaf, |child, _| WirePlanNode {
        id: 0,
        name: "Inner".to_owned(),
        args: vec![],
        children: vec![child],
        profile: None,
    });
    WirePlanDocument {
        segments: vec![root],
    }
}

// ---- server, run path (grpc.rs) ------------------------------------------------------------

/// `grpc.rs:197-214`: the `tonic::Status` details payload of `status_for`.
fn status_details(code: ErrorCode, partial_plan: Option<&WirePlanDocument>) -> Bytes {
    let message = code.public_message().to_owned();
    let detail = proto::ErrorDetail {
        format_version: WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(code))),
        message: message.clone(),
        partial_plan: partial_plan
            .and_then(|plan| proto::wire_plan_document_to_proto_checked(plan).ok()),
    };
    Bytes::from(proto::encode_error_detail(&detail))
}

#[derive(Debug, PartialEq)]
enum QueryMode {
    Auto,
    Read,
    Write,
}

/// `grpc.rs:374-380`.
fn query_mode_for(mode: i32) -> Result<QueryMode, WireError> {
    Ok(match proto::proto_execution_mode(mode)? {
        WireExecutionMode::Auto => QueryMode::Auto,
        WireExecutionMode::Read => QueryMode::Read,
        WireExecutionMode::Write => QueryMode::Write,
    })
}

/// `grpc.rs:383-391`.
fn header_row_batch(columns: &[String]) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Header(proto::RunHeader {
            columns: columns.to_vec(),
        })),
    }
}

/// `grpc.rs:395-413`.
fn complete_row_batch(
    rows_returned: u64,
    query_handle: &WireQueryHandle,
    effective_deadline: Option<WireEffectiveDeadline>,
) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Terminal(proto::TerminalEnvelope {
            format_version: WIRE_VERSION.0,
            handle: Some(proto::wire_query_handle_to_proto(query_handle)),
            effective_deadline: effective_deadline
                .as_ref()
                .map(proto::wire_effective_deadline_to_proto),
            body: Some(proto::terminal_envelope::Body::Clean(
                proto::TerminalStats { rows_returned },
            )),
        })),
    }
}

/// `grpc.rs:417-426`.
fn terminal_row_batch(envelope: &WireTerminalEnvelope) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Terminal(
            proto::wire_terminal_envelope_to_proto(envelope),
        )),
    }
}

/// `grpc.rs:429-431`.
fn committed_row_batch() -> proto::RowBatch {
    proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed)
}

/// `grpc.rs:437-451` (the `Status` is reduced to its code).
fn cap_or_overflow(
    batch: proto::RowBatch,
    max_message_bytes: usize,
) -> Result<proto::RowBatch, ErrorCode> {
    if proto::row_batch_encoded_len(&batch) <= max_message_bytes {
        Ok(batch)
    } else {
        Err(ErrorCode::ResponseBufferOverflow)
    }
}

/// `grpc.rs:461-471`, over already-converted cells (`convert_value` is the W1 mirror's).
fn convert_row(cells: &[WireCell], column_capacity: usize) -> Result<proto::Row, WireError> {
    let mut values = Vec::with_capacity(column_capacity);
    for wire in cells {
        values.push(proto::wire_cell_to_checked_value(wire)?);
    }
    Ok(proto::Row { values })
}

/// `grpc.rs:476-489`: the move-out measurement.
fn measure_rows_batch(rows_msg: &mut proto::Rows) -> usize {
    let batch = proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Rows(std::mem::take(rows_msg))),
    };
    let len = proto::row_batch_encoded_len(&batch);
    if let Some(proto::row_batch::Body::Rows(rows)) = batch.body {
        *rows_msg = rows;
    }
    len
}

/// `grpc.rs:840-874`, with the outcome already converted.
fn build_write_terminal(
    conversion: Result<WireResponseBody, WireError>,
    committed_fallback: bool,
    max_response_message_bytes: usize,
    query_handle: &WireQueryHandle,
) -> Result<proto::RowBatch, ErrorCode> {
    let fallback = || {
        let mut committed = committed_row_batch();
        attach_query_handle(&mut committed, query_handle);
        Ok(committed)
    };
    match conversion {
        Ok(body) => match proto::wire_body_to_terminal_row_batch_checked(&body) {
            Ok(mut batch) => {
                attach_query_handle(&mut batch, query_handle);
                if proto::row_batch_encoded_len(&batch) <= max_response_message_bytes {
                    Ok(batch)
                } else if committed_fallback {
                    fallback()
                } else {
                    Err(ErrorCode::ResponseBufferOverflow)
                }
            }
            // A per-cell over-nest/overflow in the detailed tabular result.
            Err(cell_error) => {
                if committed_fallback {
                    fallback()
                } else {
                    Err(cell_error.code())
                }
            }
        },
        Err(error) => {
            if committed_fallback {
                fallback()
            } else {
                Err(error.code())
            }
        }
    }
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

/// `grpc.rs:1305-1330`: the Run validation chain, up to the converted parameters.
fn prepare_run(req: &proto::RunRequest) -> Result<(QueryMode, usize, WireQueryHandle), ErrorCode> {
    if req.format_version != WIRE_VERSION.0 {
        return Err(ErrorCode::UnsupportedVersion);
    }
    let query_handle = req
        .query_handle
        .as_ref()
        .ok_or(ErrorCode::InvalidArgument)
        .and_then(|handle| {
            proto::proto_query_handle_to_wire(handle).map_err(|error| error.code())
        })?;
    if req
        .requested_deadline
        .as_ref()
        .is_some_and(|deadline| deadline.timeout_ms == 0)
    {
        return Err(ErrorCode::InvalidArgument);
    }
    let mode = query_mode_for(req.mode).map_err(|e| e.code())?;
    let cells = proto::run_request_params(req).map_err(|e| e.code())?;
    let params = convert_wire_params(&cells).map_err(|e| e.code())?;
    Ok((mode, params.len(), query_handle))
}

/// `tests/phase5_gate.rs:5845-5856`.
fn grpc_run_request(
    statement: &str,
    mode: grax_wire::proto::ExecutionMode,
) -> grax_wire::proto::RunRequest {
    grax_wire::proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.to_owned(),
        parameters: vec![],
        mode: mode as i32,
        query_handle: next_proto_query_handle(),
        ..Default::default()
    }
}

#[test]
fn run_path_shapes() {
    // tests/phase5_gate.rs:6888-6935: parameters built from wire cells.
    let params = BTreeMap::from([("p".to_owned(), WireCell::Int(1))]);
    let grpc_params: Vec<proto::Parameter> = params
        .iter()
        .map(|(name, cell)| proto::Parameter {
            name: name.clone(),
            value: Some(proto::wire_cell_to_value(cell)),
        })
        .collect();
    let mut request = grpc_run_request("RETURN $p AS p", proto::ExecutionMode::Read);
    request.parameters = grpc_params;
    request.requested_deadline = Some(proto::RequestedDeadline { timeout_ms: 1 });
    let (mode, count, handle) = prepare_run(&request).expect("valid request");
    assert_eq!(
        (mode, count, &handle),
        (QueryMode::Read, 1, &next_query_handle())
    );
    // src/phase5_gate.rs:3851-3862: a hand-built `Value` literal.
    let literal = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: "RETURN $p AS v".to_owned(),
        parameters: vec![proto::Parameter {
            name: "p".to_owned(),
            value: Some(proto::Value {
                kind: Some(proto::value::Kind::StringValue("x".repeat(8))),
            }),
        }],
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&next_query_handle())),
        ..Default::default()
    };
    assert!(prepare_run(&literal).is_ok());
    let mut no_handle = literal.clone();
    no_handle.query_handle = None;
    assert_eq!(
        prepare_run(&no_handle).err(),
        Some(ErrorCode::InvalidArgument)
    );
    for mode in [proto::ExecutionMode::Auto, proto::ExecutionMode::Write] {
        assert!(query_mode_for(mode as i32).is_ok());
    }
    assert_eq!(
        query_mode_for(proto::ExecutionMode::Unspecified as i32),
        Err(WireError::UnknownEnum)
    );

    let deadline = WireEffectiveDeadline {
        timeout_ms: 100,
        clamped: false,
    };
    let columns = vec!["n".to_owned()];
    for batch in [
        header_row_batch(&columns),
        complete_row_batch(1, &handle, Some(deadline)),
        committed_row_batch(),
    ] {
        assert!(cap_or_overflow(batch, 1 << 20).is_ok());
    }
    let envelope = WireTerminalEnvelope {
        format_version: WIRE_VERSION,
        handle: Some(handle.clone()),
        effective_deadline: None,
        body: WireTerminalBody::Reason {
            reason: WireTerminalReason::Deadline,
            stats: WireTerminalStats { rows_returned: 0 },
        },
    };
    assert_eq!(
        cap_or_overflow(terminal_row_batch(&envelope), 1),
        Err(ErrorCode::ResponseBufferOverflow)
    );

    let mut rows_msg = proto::Rows {
        rows: vec![convert_row(&[WireCell::Int(1), WireCell::Null], 2).expect("row")],
    };
    let measured = measure_rows_batch(&mut rows_msg);
    assert_eq!(rows_msg.rows.len(), 1, "moved back out");
    assert!(measured > 0);

    let write = WireResponseBody::Write {
        columns,
        rows: vec![vec![WireCell::Int(1)]],
        stats: WireStats { rows_returned: 1 },
    };
    let batch = build_write_terminal(Ok(write.clone()), true, 1 << 20, &handle).expect("fits");
    assert!(batch.handle.is_some());
    let fallback = build_write_terminal(
        Ok(write),
        true,
        proto::committed_row_batch_encoded_len(),
        &handle,
    );
    assert!(matches!(
        fallback.expect("fallback").body,
        Some(proto::row_batch::Body::Committed(_))
    ));
    assert_eq!(
        build_write_terminal(Err(WireError::NestingTooDeep), false, 1 << 20, &handle),
        Err(ErrorCode::InvalidArgument)
    );

    // An over-deep partial plan is dropped, the detail still decodes.
    for partial in [None, Some(&plan(1)), Some(&plan(65))] {
        let details = status_details(ErrorCode::ResourceLimit, partial);
        let detail = proto::ErrorDetail::decode(details).expect("decode");
        assert_eq!(
            detail.partial_plan.is_some(),
            partial.is_some_and(|p| p.validate().is_ok())
        );
    }
}

// ---- server, unary path (grpc.rs, capabilities.rs) -----------------------------------------

/// `grpc.rs:1474-1491`.
fn cancel_inner(req: &proto::CancelRequest) -> Result<proto::CancelResponse, ErrorCode> {
    let request = proto::proto_to_cancel_request(req).map_err(|error| error.code())?;
    let _handle: WireQueryHandle = request.handle;
    let response = WireCancelResponse {
        format_version: WIRE_VERSION,
    };
    Ok(proto::wire_cancel_response_to_proto(&response))
}

/// `grpc.rs:1520-1535`.
fn schema_inner(
    wire: &WireSchemaResponse,
    max_response_message_bytes: usize,
) -> Result<proto::SchemaResponse, ErrorCode> {
    let response = proto::wire_schema_to_proto(wire);
    if proto::message_encoded_len(&response) > max_response_message_bytes {
        return Err(ErrorCode::ResponseBufferOverflow);
    }
    Ok(response)
}

/// `grpc.rs:1565-1574`.
fn health_inner(
    wire: &WireHealthResponse,
    max_health_bytes: usize,
    max_response_message_bytes: usize,
) -> Result<proto::HealthResponse, ErrorCode> {
    let response = proto::wire_health_to_proto(wire);
    if proto::message_encoded_len(&response) > max_health_bytes {
        return Err(ErrorCode::ResponseBufferOverflow);
    }
    if proto::message_encoded_len(&response) > max_response_message_bytes {
        return Err(ErrorCode::ResponseBufferOverflow);
    }
    Ok(response)
}

/// `capabilities.rs:236-244`.
fn encoded_lengths(
    advertisement: &WireCapabilityAdvertisement,
) -> Result<(usize, usize), WireError> {
    let json_len = to_json(advertisement)?.len();
    let protobuf = proto::wire_capability_advertisement_to_proto(advertisement);
    Ok((json_len, proto::message_encoded_len(&protobuf)))
}

/// `grpc.rs:309-315` and `:1931-1936`: the floor both checks read.
fn cap_accepted(max_response_message_bytes: usize) -> bool {
    let floor = proto::committed_row_batch_encoded_len();
    max_response_message_bytes >= floor
}

fn health() -> WireHealthResponse {
    WireHealthResponse {
        format_version: WIRE_VERSION,
        state: WireServiceState::Running,
        active_reads: 0,
        active_writes: 0,
        read_queue_depth: 0,
        reserved_bytes: 0,
        scheduler_id: 1,
        config_fingerprint: 2,
        capabilities: WireCapabilityAdvertisement::default(),
        storage_engine: "e".to_owned(),
        schema_version: 1,
        build_version: "v".to_owned(),
        storage_health: WireStorageHealth {
            state: WireStorageHealthState::Healthy,
            observed_state: None,
            observed_age_ms: None,
            background_errors: None,
        },
        memory_pressure: WireMemoryPressure::Clear,
        readiness: WireReadiness::Ready,
        reasons: Vec::new(),
        generation: 1,
        holds: Vec::new(),
    }
}

#[test]
fn unary_path_shapes() {
    // grpc.rs:2579-2601; phase5_fixture_corpus.rs:754-758.
    let unsupported = proto::CancelRequest {
        format_version: WIRE_VERSION.0 + 1,
        handle: None,
        control: None,
    };
    assert_eq!(
        cancel_inner(&unsupported),
        Err(ErrorCode::UnsupportedVersion)
    );
    let malformed = proto::CancelRequest {
        format_version: WIRE_VERSION.0,
        handle: None,
        control: None,
    };
    assert_eq!(cancel_inner(&malformed), Err(ErrorCode::InvalidArgument));
    let cancel_request = proto::CancelRequest {
        format_version: WIRE_VERSION.0,
        handle: Some(proto::wire_query_handle_to_proto(&next_query_handle())),
        control: None,
    };
    assert_eq!(
        cancel_inner(&cancel_request).map(|r| r.format_version),
        Ok(WIRE_VERSION.0)
    );

    let schema = WireSchemaResponse {
        format_version: WIRE_VERSION,
        labels: vec!["Person".to_owned()],
        relationship_types: vec![],
        property_keys: vec![],
    };
    assert!(schema_inner(&schema, 1 << 20).is_ok());
    assert_eq!(
        schema_inner(&schema, 1),
        Err(ErrorCode::ResponseBufferOverflow)
    );

    // R2-3: the exact `message_encoded_len` shape over all three message types.
    let response = health_inner(&health(), 1 << 16, 1 << 20).expect("fits");
    assert_eq!(
        proto::message_encoded_len(&response),
        response.encoded_len()
    );
    let (json_len, protobuf_len) =
        encoded_lengths(&WireCapabilityAdvertisement::default()).expect("lengths");
    assert!(json_len > 0 && protobuf_len > 0);

    // capabilities.rs:294-297.
    let advertisement = WireCapabilityAdvertisement::default();
    let protobuf = proto::wire_capability_advertisement_to_proto(&advertisement);
    let decoded =
        proto::proto_to_capability_advertisement(&protobuf).expect("decode protobuf mirror");
    assert_eq!(decoded, advertisement);

    // phase5_fixture_corpus.rs:825-827.
    assert!(cap_accepted(proto::committed_row_batch_encoded_len()));
    assert!(!cap_accepted(proto::committed_row_batch_encoded_len() - 1));
}

// ---- clients and tests -----------------------------------------------------------------------

/// `tests/support/grpc.rs:232-247`.
struct GrpcOutcome {
    messages: Vec<Bytes>,
    details: Option<Bytes>,
}

impl GrpcOutcome {
    fn decode_all<M: Message + Default>(&self) -> Vec<M> {
        self.messages
            .iter()
            .map(|m| M::decode(m.clone()).expect("decode gRPC message"))
            .collect()
    }

    fn decode_one<M: Message + Default>(&self) -> M {
        assert_eq!(self.messages.len(), 1);
        M::decode(self.messages[0].clone()).expect("decode gRPC message")
    }
}

/// `tests/support/grpc.rs:95-107`: the request is encoded before framing.
fn call_message<M: Message>(message: &M) -> Vec<u8> {
    message.encode_to_vec()
}

/// `http.rs:1738-1791`: the HTTP-side gRPC cancel client.
fn grpc_cancel(request: &WireCancelRequest) -> Result<WireCancelResponse, ErrorCode> {
    let payload = proto::wire_cancel_request_to_proto(request).encode_to_vec();
    let server = proto::CancelRequest::decode(payload.as_slice()).expect("server decode");
    let framed = cancel_inner(&server)?.encode_to_vec();
    let response =
        proto::CancelResponse::decode(&framed[..]).expect("decode CancelResponse payload");
    Ok(proto::proto_to_cancel_response(&response)
        .expect("server-produced cancel response is valid"))
}

#[test]
fn client_and_test_shapes() {
    // src/phase5_gate.rs:3296-3297, :4375-4385.
    let handle = next_query_handle();
    let outcome = GrpcOutcome {
        messages: vec![
            Bytes::from(header_row_batch(&["n".to_owned()]).encode_to_vec()),
            Bytes::from(complete_row_batch(1, &handle, None).encode_to_vec()),
        ],
        details: Some(status_details(ErrorCode::InternalError, None)),
    };
    let batches = outcome.decode_all::<proto::RowBatch>();
    let Some(proto::row_batch::Body::Terminal(terminal)) = batches[1].body.clone() else {
        panic!("a terminal envelope");
    };
    let envelope =
        proto::proto_to_terminal_envelope(&terminal).expect("decode the projected terminal");
    assert_eq!(envelope.handle, Some(handle.clone()));
    assert!(matches!(envelope.body, WireTerminalBody::Clean { .. }));

    // src/phase5_gate.rs:263-270.
    let details = outcome.details.clone().expect("details");
    let detail = proto::ErrorDetail::decode(details.clone()).expect("decode gRPC error detail");
    let detail_code = proto::ErrorCode::try_from(detail.code).expect("known error code");
    assert_eq!(
        proto::proto_error_code_to_wire(detail_code).expect("lossless code"),
        WireErrorCode::InternalError
    );
    assert_eq!(
        <proto::ErrorDetail as prost::Message>::decode(&details[..]),
        Ok(detail)
    );

    // src/phase5_gate.rs:196-205 (R2-3: `message_encoded_len` on the client side too).
    let one = GrpcOutcome {
        messages: vec![Bytes::from(
            proto::wire_health_to_proto(&health()).encode_to_vec(),
        )],
        details: None,
    };
    let grpc_health = one.decode_one::<proto::HealthResponse>();
    assert!(proto::message_encoded_len(&grpc_health) <= 1 << 16);
    assert_eq!(grpc_health.state, proto::ServiceState::Running as i32);
    let grpc_health = proto::proto_health_to_wire(&grpc_health).expect("decode gRPC health");
    assert_eq!(grpc_health.capabilities.format_version, WIRE_VERSION);
    // tests/phase5_gate.rs:6745-6755.
    let reread = proto::wire_health_to_proto(&grpc_health);
    assert_eq!(
        reread.capabilities,
        Some(proto::wire_capability_advertisement_to_proto(
            &WireCapabilityAdvertisement::default()
        ))
    );

    // tests/phase5_gate.rs:5986-5996.
    let ddl_batch = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Ddl {
        job_id: 1,
        index_id: 1,
        generation: 0,
        state: WireIndexJobState::Building,
    });
    let Some(proto::row_batch::Body::DdlResult(ddl)) = ddl_batch.body else {
        panic!("a ddl result");
    };
    assert_eq!((ddl.job_id, ddl.index_id, ddl.generation), (1, 1, 0));
    assert_eq!(
        proto::proto_job_state_to_wire(
            proto::IndexJobState::try_from(ddl.state).expect("known job state")
        ),
        Ok(WireIndexJobState::Building)
    );

    // tests/phase5_gate.rs:5664-5672, :5945-5953, :11530-11542.
    let detail =
        proto::ErrorDetail::decode(status_details(ErrorCode::ResourceLimit, Some(&plan(2))))
            .expect("decode ErrorDetail");
    let decoded_plan =
        proto::plan_document_to_wire(detail.partial_plan.as_ref().expect("partial plan present"))
            .expect("partial plan converts");
    assert_eq!(decoded_plan, plan(2));

    // phase5_fixture_corpus.rs:792-805.
    let effective = proto::wire_effective_deadline_to_proto(&WireEffectiveDeadline {
        timeout_ms: 300_000,
        clamped: true,
    });
    let held = Some(effective);
    let effective = held.clone().expect("effective deadline");
    assert_eq!(
        proto::proto_effective_deadline_to_wire(&effective),
        grax_wire::WireEffectiveDeadline {
            timeout_ms: 300_000,
            clamped: true,
        }
    );

    // phase5_fixture_corpus.rs:570-581, :640-648.
    let rows = proto::Rows {
        rows: vec![convert_row(&[WireCell::Str("a".to_string())], 1).expect("row")],
    };
    let expected_rows = rows
        .rows
        .iter()
        .map(|row| proto::row_to_wire_cells(row).expect("must convert"))
        .collect::<Vec<_>>();
    assert_eq!(
        expected_rows,
        vec![vec![grax_wire::WireCell::Str("a".to_string())]]
    );

    // tests/phase5_gate.rs:6232-6238.
    let http_logical = WireCell::List(vec![WireCell::Bytes(vec![1]), WireCell::Float(-0.0)]);
    let grpc_logical = proto::value_to_wire_cell(&proto::wire_cell_to_value(&http_logical))
        .expect("gRPC value round-trips");
    assert_eq!(grpc_logical, http_logical);

    // http.rs:1743-1791.
    let request = WireCancelRequest {
        format_version: WIRE_VERSION,
        handle: handle.clone(),
        control: WireControlMetadata::default(),
    };
    assert_eq!(
        grpc_cancel(&request),
        Ok(WireCancelResponse {
            format_version: WireVersion::CURRENT
        })
    );

    // benches/phase5_protocol/workload.rs:158-180 and protobuf.rs:63-86.
    let wire = grax_wire::proto::RunRequest {
        format_version: grax_wire::WIRE_VERSION.0,
        statement: "MATCH (n {key: $key}) RETURN n".to_owned(),
        parameters: vec![grax_wire::proto::Parameter {
            name: "key".to_owned(),
            value: Some(grax_wire::proto::wire_cell_to_value(
                &grax_wire::WireCell::Int(42),
            )),
        }],
        mode: grax_wire::proto::ExecutionMode::Auto as i32,
        query_handle: Some(grax_wire::proto::wire_query_handle_to_proto(&handle)),
        ..Default::default()
    };
    let request_bytes_buf = call_message(&wire);
    let decoded_request = grax_wire::proto::RunRequest::decode(request_bytes_buf.as_slice())
        .expect("decoding the just-encoded request succeeds");
    // tests/phase5_protocol.rs:2609-2622.
    let protobuf_key = decoded_request
        .parameters
        .iter()
        .find(|param| param.name == "key")
        .and_then(|param| param.value.as_ref())
        .and_then(|value| value.kind.as_ref());
    assert!(matches!(
        protobuf_key,
        Some(grax_wire::proto::value::Kind::IntValue(42))
    ));
    let encoded = committed_row_batch().encode_to_vec();
    let decoded = grax_wire::proto::RowBatch::decode(encoded.as_slice())
        .expect("decoding the just-encoded response batch succeeds");
    assert_eq!(decoded, committed_row_batch());
}

// ---- enums, oneofs, bounds and derives -------------------------------------------------------

/// Every `row_batch::Body` arm, wildcard-free (the census's 7 arms).
fn arm_name(body: &proto::row_batch::Body) -> &'static str {
    match body {
        proto::row_batch::Body::Header(_) => "header",
        proto::row_batch::Body::Rows(_) => "rows",
        proto::row_batch::Body::Terminal(_) => "terminal",
        proto::row_batch::Body::WriteResult(_) => "write_result",
        proto::row_batch::Body::DdlResult(_) => "ddl_result",
        proto::row_batch::Body::Plan(_) => "plan",
        proto::row_batch::Body::Committed(_) => "committed",
    }
}

/// W3 holistic N1: a new protobuf state fails to compile here.
fn proto_state_name(state: proto::ServiceState) -> &'static str {
    match state {
        proto::ServiceState::Unspecified => "unspecified",
        proto::ServiceState::Running => "running",
        proto::ServiceState::Draining => "draining",
        proto::ServiceState::Stopping => "stopping",
        proto::ServiceState::Stopped => "stopped",
        proto::ServiceState::Failed => "failed",
    }
}

/// W3 holistic N1: a new wire state fails to compile here. The pairing is the one
/// `tests/phase5_gate.rs:10113-10426` and `grpc.rs:4236-4587` assert per state.
fn expected_proto(state: WireServiceState) -> proto::ServiceState {
    match state {
        WireServiceState::Running => proto::ServiceState::Running,
        WireServiceState::Draining => proto::ServiceState::Draining,
        WireServiceState::Stopping => proto::ServiceState::Stopping,
        WireServiceState::Stopped => proto::ServiceState::Stopped,
        WireServiceState::Failed => proto::ServiceState::Failed,
    }
}

/// `build.rs:72-77` binds these as the tonic service's message types.
fn assert_rpc<T: prost::Message + Default + Send + Sync + 'static>() {}

#[test]
fn enum_oneof_and_bound_shapes() {
    let handle = next_query_handle();
    let bodies = [
        header_row_batch(&[]),
        proto::RowBatch {
            format_version: WIRE_VERSION.0,
            handle: None,
            body: Some(proto::row_batch::Body::Rows(proto::Rows { rows: vec![] })),
        },
        complete_row_batch(0, &handle, None),
        proto::wire_body_to_terminal_row_batch(&WireResponseBody::Rows {
            columns: vec![],
            rows: vec![],
            stats: WireStats { rows_returned: 0 },
        }),
        proto::wire_body_to_terminal_row_batch(&WireResponseBody::Ddl {
            job_id: 0,
            index_id: 0,
            generation: 0,
            state: WireIndexJobState::Online,
        }),
        proto::wire_body_to_terminal_row_batch(&WireResponseBody::Plan { plan: plan(0) }),
        committed_row_batch(),
    ];
    let names: Vec<_> = bodies
        .iter()
        .map(|batch| arm_name(batch.body.as_ref().expect("body")))
        .collect();
    assert_eq!(
        names,
        [
            "header",
            "rows",
            "terminal",
            "write_result",
            "ddl_result",
            "plan",
            "committed"
        ]
    );

    for state in [
        WireServiceState::Running,
        WireServiceState::Draining,
        WireServiceState::Stopping,
        WireServiceState::Stopped,
        WireServiceState::Failed,
    ] {
        let mut wire = health();
        wire.state = state;
        let response = proto::wire_health_to_proto(&wire);
        // grpc.rs:4137.
        let decoded = proto::ServiceState::try_from(response.state)
            .expect("a known ServiceState discriminant");
        assert_eq!(decoded, expected_proto(state));
        assert_ne!(proto_state_name(decoded), "unspecified");
    }
    assert_eq!(
        proto_state_name(proto::ServiceState::Unspecified),
        "unspecified"
    );

    assert_rpc::<proto::RunRequest>();
    assert_rpc::<proto::RowBatch>();
    assert_rpc::<proto::AdminRequest>();
    assert_rpc::<proto::HealthResponse>();
    assert_rpc::<proto::CancelRequest>();
    assert_rpc::<proto::SchemaResponse>();
    assert_rpc::<proto::CancelResponse>();

    // grpc.rs:1546-1549, `{other:?}` panics, `.clone()` and `PartialEq` on messages.
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    assert_eq!(admin.clone(), admin);
    assert!(format!("{:?}", bodies[0].body).contains("Header"));

    // The member scan's `.r#type` (grax-server/tests/phase5_gate.rs:5103, a prost descriptor)
    // and `.key` (grax-server/tests/phase5_protocol.rs:3444, a Cypher string) forms, read off a
    // converted edge.
    let edge = WireCell::Edge(grax_wire::WireEdge {
        db: grax_core::DatabaseId(1),
        id: grax_core::EdgeId(1),
        ty: "KNOWS".to_owned(),
        src: grax_core::NodeId(1),
        dst: grax_core::NodeId(2),
        props: BTreeMap::from([("k".to_owned(), WireCell::Null)]),
    });
    let Some(proto::value::Kind::Edge(edge)) = proto::wire_cell_to_value(&edge).kind else {
        panic!("a wire edge converts to a `proto::Edge`");
    };
    assert_eq!(
        (edge.r#type.as_str(), edge.properties[0].key.as_str()),
        ("KNOWS", "k")
    );
}

// ---- coverage and the U-44 constants ---------------------------------------------------------

const FUNCTIONS: [&str; 33] = [
    "proto_error_code_to_wire",
    "wire_error_code_to_proto",
    "proto_execution_mode",
    "proto_job_state_to_wire",
    "proto_query_handle_to_wire",
    "wire_query_handle_to_proto",
    "proto_effective_deadline_to_wire",
    "wire_effective_deadline_to_proto",
    "value_to_wire_cell",
    "wire_cell_to_value",
    "row_to_wire_cells",
    "run_request_params",
    "run_request_params_with_limit",
    "wire_schema_to_proto",
    "wire_health_to_proto",
    "proto_health_to_wire",
    "wire_capability_advertisement_to_proto",
    "proto_to_capability_advertisement",
    "proto_to_cancel_request",
    "proto_to_cancel_response",
    "wire_cancel_request_to_proto",
    "wire_cancel_response_to_proto",
    "proto_to_terminal_envelope",
    "wire_terminal_envelope_to_proto",
    "plan_document_to_wire",
    "wire_body_to_terminal_row_batch",
    "wire_cell_to_checked_value",
    "committed_row_batch_encoded_len",
    "row_batch_encoded_len",
    "message_encoded_len",
    "wire_plan_document_to_proto_checked",
    "wire_body_to_terminal_row_batch_checked",
    "encode_error_detail",
];

fn read_test(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|_| panic!("read {name}"))
}

#[test]
fn mirror_covers_all_33_functions() {
    let request = grpc_run_request("RETURN 1", grax_wire::proto::ExecutionMode::Read);
    assert!(proto::run_request_params_with_limit(&request, 0).is_ok());
    let own = read_test("consumer_contract_proto.rs");
    for name in FUNCTIONS {
        // A mirrored call or a `.map(proto::name)` path, outside this list.
        let called =
            own.contains(&format!("proto::{name}(")) || own.contains(&format!("proto::{name})"));
        assert!(called, "{name} is not mirrored");
    }
    let lib =
        std::fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/proto.rs"))
            .expect("read src/proto.rs");
    let public = lib.matches("\npub fn ").count();
    assert_eq!(
        public,
        FUNCTIONS.len(),
        "every public proto function is listed"
    );
}

/// p7 review F1: the measured U-44 bounds are test-local in three binaries and must agree (W5-9
/// added the parity copy).
#[test]
fn u44_constants_agree_across_test_binaries() {
    let constants = |name: &str| -> BTreeMap<String, String> {
        let file = syn::parse_file(&read_test(name)).expect("parses");
        file.items
            .iter()
            .filter_map(|item| match item {
                syn::Item::Const(item)
                    if item.ident.to_string().starts_with("PROTOBUF_DECODABLE_") =>
                {
                    let syn::Expr::Lit(lit) = item.expr.as_ref() else {
                        panic!("{} is a literal", item.ident);
                    };
                    let syn::Lit::Int(value) = &lit.lit else {
                        panic!("{} is an integer", item.ident);
                    };
                    Some((item.ident.to_string(), value.base10_digits().to_owned()))
                }
                _ => None,
            })
            .collect()
    };
    let values = constants("proto_values.rs");
    assert_eq!(values.len(), 2, "{values:?}");
    assert_eq!(constants("proto_checked.rs"), values);
    assert_eq!(constants("phase5_prop.rs"), values);
}
