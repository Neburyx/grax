//! Every consumer call shape and member use of the framing surface and of the admin,
//! schema, health and capability documents. The sections run framing first,
//! then admin and schema, then capabilities and health, with the signatures
//! at the end of the file.
//!
//! Each block cites the consumer line it mirrors (grax-server unless marked grax-cli; grax-server's
//! `src/phase5_gate.rs` and `tests/phase5_gate.rs` are distinct files). A missing member, field,
//! variant, derive or signature is a compile error here, before the consumers themselves can build.
//! Behaviour is proven by `bounded_framing`, `admin_documents` and `health_capabilities`; the
//! assertions here only keep each shape exercised.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use grax_core::{
    CapabilityEntry, CapabilityId, CapabilityMetadata,
    CapabilitySnapshot as CoreCapabilitySnapshot, DatabaseId, ErrorCode, IndexJobState, LabelId,
    NodeId, NodeSnapshot, PropKeyId, PropMap, RelTypeId, ResultCell, Value,
};
use grax_wire::{
    convert_value, decode_health_response, decode_index_ddl_request, decode_index_job,
    decode_index_list, decode_response, decode_schema_response, encode_buffered_json,
    encode_buffered_json_value, encode_ndjson_record, encode_ndjson_record_capped, from_json,
    to_json, BufferedRowsWriter, EntityNameResolver, WireCapabilityAdvertisement,
    WireCapabilityEntry, WireCapabilityId, WireCapabilityMetadata, WireCell, WireEffectiveDeadline,
    WireError, WireFramingPreference, WireHealthResponse, WireIndexDdlRequest, WireIndexDescriptor,
    WireIndexJob, WireIndexJobState, WireIndexList, WireIndexState, WireJobKind,
    WireMemoryPressure, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireQueryHandle,
    WireReadiness, WireReadinessHold, WireReadinessReason, WireResponse, WireResponseBody,
    WireSchemaResponse, WireServiceState, WireStats, WireStorageHealth, WireStorageHealthState,
    WireTerminalBody, WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion,
    MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES, MAX_NESTING_DEPTH,
    MIN_RESPONSE_BYTES, WIRE_VERSION,
};

const OVERFLOW: WireError = WireError::ResponseBufferOverflow;

fn query_handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes([7; 16])
}

/// The longest effective deadline: `false` is longer than `true`.
const LONGEST_DEADLINE: WireEffectiveDeadline = WireEffectiveDeadline {
    timeout_ms: u64::MAX,
    clamped: false,
};

/// The two caps the handlers read: `state.max_response_bytes` and
/// `state.service.max_batch_bytes()` (`http.rs:1048-1049`, `:1110-1111`; `admin.rs:157-158`).
struct AppState {
    max_response_bytes: usize,
    max_batch_bytes: usize,
}

const AMPLE: AppState = AppState {
    max_response_bytes: 1 << 20,
    max_batch_bytes: 1 << 20,
};

// ---- adapter plumbing ----------------------------------------------------------------------

/// `http.rs:757-794`: the adapter's failure surface; wire errors ride tuple-variant constructors
/// (`.map_err(HttpAdapterError::Encode)`, `admin.rs:107` `.map_err(HttpAdapterError::Decode)`), and
/// a failed capability snapshot keeps only its code (`http.rs:731-733`).
#[derive(Debug)]
enum HttpAdapterError {
    Decode(WireError),
    Encode(WireError),
    Capability(FailureCode),
}

/// What `json_response` and `ndjson_response_with_status` hand to axum.
#[derive(Debug)]
struct Response {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

/// `http.rs:1512-1514`: the bytes are already wire-encoded upstream.
fn json_response(status: u16, bytes: Vec<u8>) -> Response {
    Response {
        status,
        content_type: "application/json",
        body: bytes,
    }
}

/// `http.rs:1505-1512`.
fn ndjson_response_with_status(status: u16, bytes: Vec<u8>) -> Response {
    Response {
        status,
        content_type: "application/x-ndjson",
        body: bytes,
    }
}

/// `http.rs:1499-1501`.
fn ndjson_response(bytes: Vec<u8>) -> Response {
    ndjson_response_with_status(200, bytes)
}

/// `http.rs:1470-1474`: two individually capped lines become the one primed first frame.
fn join_primed_lines(first: String, second: String) -> Vec<u8> {
    let mut bytes = first.into_bytes();
    bytes.extend_from_slice(second.as_bytes());
    bytes
}

// ---- encoders and size checks --------------------------------------------------------------

/// `http.rs:217-239`: one admitted-failure terminal, buffered or as one NDJSON record; the envelope
/// moves by value into the NDJSON arm.
fn encode_admitted_terminal(
    framing: WireFramingPreference,
    status: u16,
    code: ErrorCode,
    envelope: WireTerminalEnvelope,
    cap: usize,
    code_out: &mut Option<ErrorCode>,
) -> Result<Response, HttpAdapterError> {
    let response = match framing {
        WireFramingPreference::Json => {
            encode_buffered_json_value(&envelope, cap).map(|body| json_response(status, body))
        }
        WireFramingPreference::Ndjson => {
            encode_ndjson_record_capped(&WireNdjsonRecord::Terminal(envelope), cap)
                .map(|line| ndjson_response_with_status(status, line.into_bytes()))
        }
    }
    .map_err(HttpAdapterError::Encode)?;
    *code_out = Some(code);
    Ok(response)
}

/// `http.rs:1034-1098`: a converted write outcome is re-stamped, size-checked and cap-encoded; a
/// durable commit whose detail cannot be encoded degrades to `Committed`.
fn encode_write(
    framing: WireFramingPreference,
    conversion: Result<WireResponse, WireError>,
    query_handle: &WireQueryHandle,
    effective_deadline: Option<WireEffectiveDeadline>,
    state: &AppState,
    committed_fallback: bool,
) -> Result<Response, HttpAdapterError> {
    let conversion = conversion.map(|mut wire| {
        wire.handle = Some(query_handle.clone());
        wire.effective_deadline = effective_deadline;
        wire
    });
    match framing {
        WireFramingPreference::Json => {
            let encoded = conversion.and_then(|wire| {
                wire.validate_response_sizes(state.max_batch_bytes)?;
                encode_buffered_json(&wire, state.max_response_bytes)
            });
            let bytes = match encoded {
                Ok(bytes) => bytes,
                Err(_) if committed_fallback => {
                    let committed = WireResponse {
                        handle: Some(query_handle.clone()),
                        effective_deadline,
                        format_version: WIRE_VERSION,
                        body: WireResponseBody::Committed,
                    };
                    encode_buffered_json(&committed, state.max_response_bytes).expect(
                        "Committed envelope always fits above MIN_RESPONSE_BYTES floor enforced by router()",
                    )
                }
                Err(error) => return Err(HttpAdapterError::Encode(error)),
            };
            Ok(json_response(200, bytes))
        }
        WireFramingPreference::Ndjson => {
            let encoded = conversion.and_then(|wire| {
                wire.validate_response_sizes(state.max_batch_bytes)?;
                encode_ndjson_record_capped(&wire, state.max_response_bytes)
            });
            let line = match encoded {
                Ok(line) => line,
                Err(_) if committed_fallback => {
                    let committed = WireResponse {
                        handle: Some(query_handle.clone()),
                        effective_deadline,
                        format_version: WIRE_VERSION,
                        body: WireResponseBody::Committed,
                    };
                    encode_ndjson_record_capped(&committed, state.max_response_bytes).expect(
                        "newline-inclusive Committed envelope fits above MIN_RESPONSE_BYTES floor enforced by router()",
                    )
                }
                Err(error) => return Err(HttpAdapterError::Encode(error)),
            };
            Ok(ndjson_response(line.into_bytes()))
        }
    }
}

/// `admin.rs:150-175`: the admin DDL wrapper's `Ddl` body as 202, or a handle-free `Committed` 200.
fn encode_ddl(
    conversion: Result<WireResponse, WireError>,
    state: &AppState,
    committed_fallback: bool,
) -> Result<Response, HttpAdapterError> {
    let encoded = conversion.and_then(|wire| {
        wire.validate_response_sizes(state.max_batch_bytes)?;
        encode_buffered_json(&wire, state.max_response_bytes)
    });
    match encoded {
        Ok(bytes) => Ok(json_response(202, bytes)),
        Err(_) if committed_fallback => {
            let committed = WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: WIRE_VERSION,
                body: WireResponseBody::Committed,
            };
            let bytes = encode_buffered_json(&committed, state.max_response_bytes).expect(
                "Committed envelope always fits above the MIN_RESPONSE_BYTES floor enforced by router()",
            );
            Ok(json_response(200, bytes))
        }
        Err(error) => Err(HttpAdapterError::Encode(error)),
    }
}

/// `http.rs:1419-1436`: convert a borrowed row through an unsized resolver, check each cell against
/// the batch cap, then cap-encode its row record.
fn encode_ndjson_row(
    row: &[ResultCell],
    resolver: &dyn EntityNameResolver,
    column_capacity: usize,
    max_batch_bytes: usize,
) -> Result<String, WireError> {
    let mut values = Vec::with_capacity(column_capacity);
    for cell in row {
        values.push(convert_value(cell, resolver)?);
    }
    for cell in &values {
        cell.validate_response_size(max_batch_bytes)?;
    }
    encode_ndjson_record_capped(
        &WireNdjsonRecord::Row(WireNdjsonRow { values }),
        max_batch_bytes,
    )
}

/// `http.rs:404-413`, `:532-539`: a capped body line, or the code the live handle is aborted with.
fn body_line(record: &WireNdjsonRecord, max_batch_bytes: usize) -> Result<Vec<u8>, ErrorCode> {
    match encode_ndjson_record_capped(record, max_batch_bytes) {
        Ok(line) => Ok(line.into_bytes()),
        Err(error) => Err(error.code()),
    }
}

/// grax-cli `machine_render.rs:11-13`: `Conversion(#[from] WireError)`, so `?` converts.
#[derive(Debug)]
enum MachineRenderError {
    Conversion(WireError),
}

impl From<WireError> for MachineRenderError {
    fn from(error: WireError) -> Self {
        Self::Conversion(error)
    }
}

/// grax-cli `presentation.rs:398-425`: uncapped newline-terminated records appended to one string.
fn render_ndjson(columns: &[String], rows: &[Vec<WireCell>]) -> Result<String, MachineRenderError> {
    let header = WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: columns.to_vec(),
    });
    let mut out = encode_ndjson_record(&header)?;
    let mut rows_returned: u64 = 0;
    for row in rows {
        let record = WireNdjsonRecord::Row(WireNdjsonRow {
            values: row.clone(),
        });
        out.push_str(&encode_ndjson_record(&record)?);
        rows_returned += 1;
    }
    out.push_str(&encode_ndjson_record(&WireNdjsonRecord::Terminal(
        WireTerminalEnvelope {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: WireTerminalBody::Clean {
                stats: WireTerminalStats { rows_returned },
            },
        },
    ))?);
    Ok(out)
}

fn write_response(rows: Vec<Vec<WireCell>>) -> WireResponse {
    let rows_returned = rows.len() as u64;
    WireResponse {
        format_version: WIRE_VERSION,
        handle: None,
        effective_deadline: None,
        body: WireResponseBody::Write {
            columns: vec!["n".to_owned()],
            rows,
            stats: WireStats { rows_returned },
        },
    }
}

fn nested(depth: usize) -> WireCell {
    let mut cell = WireCell::Int(0);
    for _ in 0..depth {
        cell = WireCell::List(vec![cell]);
    }
    cell
}

/// `http.rs:163-200` (`admitted_terminal_envelope`): an admitted deadline terminal.
fn deadline_terminal() -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WIRE_VERSION,
        handle: Some(query_handle()),
        effective_deadline: Some(LONGEST_DEADLINE),
        body: WireTerminalBody::Reason {
            reason: WireTerminalReason::Deadline,
            stats: WireTerminalStats { rows_returned: 0 },
        },
    }
}

#[test]
fn buffered_and_ndjson_encoder_shapes() {
    let mut code_out = None;
    let json = encode_admitted_terminal(
        WireFramingPreference::Json,
        504,
        ErrorCode::DeadlineExceeded,
        deadline_terminal(),
        AMPLE.max_response_bytes,
        &mut code_out,
    )
    .expect("terminal fits");
    assert_eq!(code_out, Some(ErrorCode::DeadlineExceeded));
    assert_eq!((json.status, json.content_type), (504, "application/json"));
    assert_eq!(
        json.body,
        to_json(&deadline_terminal()).unwrap().into_bytes()
    );
    let mut code_out = None;
    let ndjson = encode_admitted_terminal(
        WireFramingPreference::Ndjson,
        504,
        ErrorCode::DeadlineExceeded,
        deadline_terminal(),
        json.body.len(),
        &mut code_out,
    );
    // The newline does not fit at the buffered length, and `code_out` stays unset.
    assert!(matches!(ndjson, Err(HttpAdapterError::Encode(OVERFLOW))));
    assert_eq!(code_out, None);

    // http.rs:1036-1098: a write that fits, in both framings.
    let write = write_response(vec![vec![WireCell::Int(1)]]);
    let handle = query_handle();
    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let response = encode_write(framing, Ok(write.clone()), &handle, None, &AMPLE, true)
            .expect("a small write encodes");
        let body = String::from_utf8(response.body).unwrap();
        let decoded = decode_response(body.trim_end().as_bytes()).unwrap();
        assert_eq!(decoded.handle.as_ref(), Some(&handle));
        assert_eq!(decoded.body, write.body);
        assert_eq!(response.status, 200);
    }
    // A conversion error that is not a durable commit is the adapter's encode error.
    let failed = encode_write(
        WireFramingPreference::Json,
        Err(WireError::Codec("names".to_owned())),
        &handle,
        None,
        &AMPLE,
        false,
    );
    assert!(matches!(
        failed,
        Err(HttpAdapterError::Encode(WireError::Codec(_)))
    ));

    // admin.rs:150-175: a `Ddl` body is 202; a size-check failure on a durable commit is 200.
    let ddl = WireResponse {
        format_version: WIRE_VERSION,
        handle: None,
        effective_deadline: None,
        body: WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: WireIndexJobState::Building,
        },
    };
    assert_eq!(encode_ddl(Ok(ddl), &AMPLE, true).unwrap().status, 202);
    let tiny_cells = AppState {
        max_response_bytes: AMPLE.max_response_bytes,
        max_batch_bytes: 1,
    };
    let degraded = encode_ddl(
        Ok(write_response(vec![vec![WireCell::Str("xx".to_owned())]])),
        &tiny_cells,
        true,
    )
    .unwrap();
    assert_eq!(degraded.status, 200);
    assert_eq!(
        decode_response(&degraded.body).unwrap().body,
        WireResponseBody::Committed
    );
    assert!(matches!(
        encode_ddl(Err(OVERFLOW), &AMPLE, false),
        Err(HttpAdapterError::Encode(OVERFLOW))
    ));

    // http.rs:1419-1436: rows through an unsized resolver; a cell over the batch cap is refused.
    let names: &dyn EntityNameResolver = &OwnedEntityNames;
    let row = [ResultCell::Value(Value::Int(1)), person()];
    let line = encode_ndjson_row(&row, names, 2, AMPLE.max_batch_bytes).unwrap();
    let header = encode_ndjson_record_capped(
        &WireNdjsonRecord::Header(WireNdjsonHeader {
            format_version: WIRE_VERSION,
            columns: vec!["n".to_owned(), "p".to_owned()],
        }),
        AMPLE.max_batch_bytes,
    )
    .unwrap();
    let primed = join_primed_lines(header.clone(), line.clone());
    assert_eq!(primed, format!("{header}{line}").into_bytes());
    let long = [ResultCell::Value(Value::Str("hello".to_owned()))];
    assert_eq!(encode_ndjson_row(&long, names, 1, 4), Err(OVERFLOW));
    let unknown = [ResultCell::Node(NodeSnapshot {
        labels: vec![LabelId(99)],
        ..person_snapshot()
    })];
    assert!(matches!(
        encode_ndjson_row(&unknown, names, 1, AMPLE.max_batch_bytes),
        Err(WireError::UnresolvedName { .. })
    ));

    // http.rs:404-413: the encode error's code goes to the abort.
    let record = WireNdjsonRecord::Terminal(deadline_terminal());
    let encoded = body_line(&record, AMPLE.max_batch_bytes).unwrap();
    assert_eq!(encoded.last(), Some(&b'\n'));
    assert_eq!(
        body_line(&record, encoded.len() - 1),
        Err(ErrorCode::ResponseBufferOverflow)
    );

    // grax-cli presentation.rs:398-425 (golden: embedded_backend.rs:1278-1283).
    let rendered = render_ndjson(&[], &[vec![]]).unwrap();
    assert_eq!(
        rendered,
        "{\"kind\":\"header\",\"format_version\":3,\"columns\":[]}\n\
         {\"kind\":\"row\",\"values\":[]}\n\
         {\"kind\":\"terminal\",\"format_version\":3,\"handle\":null,\"effective_deadline\":null,\
         \"body\":{\"kind\":\"clean\",\"stats\":{\"rows_returned\":1}}}\n"
    );
    let MachineRenderError::Conversion(error) =
        render_ndjson(&["n".to_owned()], &[vec![nested(MAX_NESTING_DEPTH + 1)]]).unwrap_err();
    assert_eq!(error, WireError::NestingTooDeep);
}

// ---- rows writer ---------------------------------------------------------------------------

const DB: DatabaseId = DatabaseId(1);

fn person_snapshot() -> NodeSnapshot {
    NodeSnapshot {
        db: DB,
        id: NodeId(1),
        labels: vec![LabelId(7)],
        props: PropMap::new(),
    }
}

fn person() -> ResultCell {
    ResultCell::Node(person_snapshot())
}

/// `resolver.rs:14`: the batch's own sized name table (label 7 only).
struct OwnedEntityNames;

impl EntityNameResolver for OwnedEntityNames {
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
        Err(WireError::UnresolvedName {
            kind: "relationship type",
            id: id.get(),
        })
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        Err(WireError::UnresolvedName {
            kind: "property key",
            id: id.get(),
        })
    }
}

/// `read_executor.rs:353-371`: `rows()` borrows the owned rows; `names()` is the batch's table.
struct ServerReadBatch {
    rows: Vec<Vec<ResultCell>>,
    names: OwnedEntityNames,
}

impl ServerReadBatch {
    fn rows(&self) -> &[Vec<ResultCell>] {
        &self.rows
    }

    fn names(&self) -> &OwnedEntityNames {
        &self.names
    }
}

/// The live read handle: its columns, its remaining batches, and `abort_with_error`
/// (`read_executor.rs:2740`).
struct ServerReadHandle {
    columns: Vec<String>,
    batches: VecDeque<ServerReadBatch>,
    aborted_with: Option<ErrorCode>,
}

impl ServerReadHandle {
    fn new(columns: &[&str], batches: Vec<Vec<Vec<ResultCell>>>) -> Self {
        Self {
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            batches: batches
                .into_iter()
                .map(|rows| ServerReadBatch {
                    rows,
                    names: OwnedEntityNames,
                })
                .collect(),
            aborted_with: None,
        }
    }

    fn columns(&self) -> &[String] {
        &self.columns
    }

    fn next_batch(&mut self) -> Option<ServerReadBatch> {
        self.batches.pop_front()
    }

    fn abort_with_error(&mut self, code: ErrorCode) {
        self.aborted_with = Some(code);
    }
}

/// `http.rs:1481-1489`: every row of a borrowed batch, through the sized resolver.
fn write_batch_rows(
    writer: &mut BufferedRowsWriter,
    batch: &ServerReadBatch,
) -> Result<(), WireError> {
    for row in batch.rows() {
        writer.write_result_row(row, batch.names())?;
    }
    Ok(())
}

/// `http.rs:1104-1161`: the buffered JSON read path (the `.await` and winner arms elided).
fn buffered_read(
    state: &AppState,
    query_handle: &WireQueryHandle,
    effective_deadline: Option<WireEffectiveDeadline>,
    handle: &mut ServerReadHandle,
) -> Result<Response, HttpAdapterError> {
    let columns = handle.columns().to_vec();
    let mut writer = match BufferedRowsWriter::start_with_cell_cap(
        state.max_response_bytes,
        state.max_batch_bytes,
        WIRE_VERSION,
        Some(query_handle.clone()),
        effective_deadline,
        &columns,
    ) {
        Ok(writer) => writer,
        Err(e) => {
            handle.abort_with_error(e.code());
            return Err(HttpAdapterError::Encode(e));
        }
    };
    loop {
        match handle.next_batch() {
            Some(batch) => {
                if let Err(e) = write_batch_rows(&mut writer, &batch) {
                    handle.abort_with_error(e.code());
                    return Err(HttpAdapterError::Encode(e));
                }
            }
            None => {
                let bytes = writer.finish().map_err(HttpAdapterError::Encode)?;
                return Ok(json_response(200, bytes));
            }
        }
    }
}

/// `to_json` of the `rows` response the writer reproduces.
fn rows_identity(
    columns: &[&str],
    effective_deadline: Option<WireEffectiveDeadline>,
    rows: &[Vec<ResultCell>],
) -> Vec<u8> {
    let rows: Vec<Vec<WireCell>> = rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| convert_value(cell, &OwnedEntityNames).unwrap())
                .collect()
        })
        .collect();
    let rows_returned = rows.len() as u64;
    let response = WireResponse {
        format_version: WIRE_VERSION,
        handle: Some(query_handle()),
        effective_deadline,
        body: WireResponseBody::Rows {
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            rows,
            stats: WireStats { rows_returned },
        },
    };
    to_json(&response).unwrap().into_bytes()
}

#[test]
fn rows_writer_shapes() {
    let rows = vec![
        vec![ResultCell::Value(Value::Int(1)), person()],
        vec![ResultCell::Value(Value::Int(2)), person()],
    ];
    let mut handle = ServerReadHandle::new(&["n", "p"], vec![rows.clone(), vec![], rows.clone()]);
    let response = buffered_read(&AMPLE, &query_handle(), None, &mut handle).unwrap();
    assert_eq!(
        (response.status, response.content_type),
        (200, "application/json")
    );
    let all: Vec<Vec<ResultCell>> = rows.iter().chain(&rows).cloned().collect();
    assert_eq!(response.body, rows_identity(&["n", "p"], None, &all));
    assert_eq!(handle.aborted_with, None);

    // A cap below the floor is refused at start, and the handle is aborted with its code.
    let below_floor = AppState {
        max_response_bytes: MIN_RESPONSE_BYTES - 1,
        max_batch_bytes: AMPLE.max_batch_bytes,
    };
    let mut handle = ServerReadHandle::new(&["n"], vec![]);
    assert!(matches!(
        buffered_read(&below_floor, &query_handle(), None, &mut handle),
        Err(HttpAdapterError::Encode(OVERFLOW))
    ));
    assert_eq!(handle.aborted_with, Some(ErrorCode::ResponseBufferOverflow));

    // A cell over the batch cap aborts mid-loop with the same code.
    let tiny_cells = AppState {
        max_response_bytes: AMPLE.max_response_bytes,
        max_batch_bytes: 4,
    };
    let mut handle = ServerReadHandle::new(
        &["s"],
        vec![vec![vec![ResultCell::Value(Value::Str(
            "hello".to_owned(),
        ))]]],
    );
    assert!(matches!(
        buffered_read(
            &tiny_cells,
            &query_handle(),
            Some(LONGEST_DEADLINE),
            &mut handle
        ),
        Err(HttpAdapterError::Encode(OVERFLOW))
    ));
    assert_eq!(handle.aborted_with, Some(ErrorCode::ResponseBufferOverflow));

    // tests/phase5_gate.rs:3731-3736: at the floor the writer starts with the mandatory handle and
    // an absent deadline (only a `Committed` envelope is guaranteed to fit with one).
    let at_floor = AppState {
        max_response_bytes: MIN_RESPONSE_BYTES,
        max_batch_bytes: AMPLE.max_batch_bytes,
    };
    let mut handle = ServerReadHandle::new(&["n"], vec![]);
    let response = buffered_read(&at_floor, &query_handle(), None, &mut handle).unwrap();
    assert_eq!(response.body, rows_identity(&["n"], None, &[]));
}

fn assert_send<T: Send>() {}

/// N5: the writer is held across `next_http_batch(..).await` inside the axum handler
/// (`http.rs:1109-1160`), so the handler's future is `Send` only if the writer is.
#[test]
fn writer_is_send() {
    assert_send::<BufferedRowsWriter>();
    let mut writer = BufferedRowsWriter::start_with_cell_cap(
        AMPLE.max_response_bytes,
        AMPLE.max_batch_bytes,
        WIRE_VERSION,
        Some(query_handle()),
        None,
        &["n".to_owned()],
    )
    .unwrap();
    let row = vec![ResultCell::Value(Value::Int(1))];
    writer.write_result_row(&row, &OwnedEntityNames).unwrap();
    let bytes = std::thread::spawn(move || writer.finish())
        .join()
        .expect("the writer moved to another thread")
        .unwrap();
    assert_eq!(bytes, rows_identity(&["n"], None, &[row]));
}

// ---- commit-truth floor --------------------------------------------------------------------

/// `http.rs:622-627`; `listener.rs:164`: the router refuses a cap below the floor up front, which is
/// what makes the committed fallback's `expect` infallible.
fn router_accepts(max_response_bytes: usize) -> bool {
    max_response_bytes >= MIN_RESPONSE_BYTES
}

#[test]
fn router_floor_shapes() {
    // tests/phase5_gate.rs:8033-8037.
    assert!(router_accepts(MIN_RESPONSE_BYTES));
    assert!(!router_accepts(MIN_RESPONSE_BYTES - 1));

    // http.rs:1053-1062, :1084-1093: at the floor, an oversize durable write degrades to the
    // largest `Committed` envelope (22-character handle, longest deadline), and the `expect` holds.
    let at_floor = AppState {
        max_response_bytes: MIN_RESPONSE_BYTES,
        max_batch_bytes: AMPLE.max_batch_bytes,
    };
    let oversize = write_response(vec![vec![WireCell::Str("x".repeat(MIN_RESPONSE_BYTES))]]);
    let handle = query_handle();
    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let response = encode_write(
            framing,
            Ok(oversize.clone()),
            &handle,
            Some(LONGEST_DEADLINE),
            &at_floor,
            true,
        )
        .expect("the committed fallback always encodes");
        assert!(response.body.len() <= MIN_RESPONSE_BYTES);
        let body = String::from_utf8(response.body).unwrap();
        let committed = decode_response(body.trim_end().as_bytes()).unwrap();
        assert_eq!(committed.body, WireResponseBody::Committed);
        assert_eq!(committed.effective_deadline, Some(LONGEST_DEADLINE));
        assert!(matches!(
            encode_write(
                framing,
                Ok(oversize.clone()),
                &handle,
                None,
                &at_floor,
                false
            ),
            Err(HttpAdapterError::Encode(OVERFLOW))
        ));
    }
}

// ---- admin and schema documents ------------------------------------------------------------

/// grax-storage `JobKind` and `IndexState`, which grax-wire cannot name (it is a leaf over
/// grax-core; grax-cli `administration.rs:27-30`).
#[derive(Clone, Copy)]
enum JobKind {
    Create,
    Drop,
}

#[derive(Clone, Copy)]
enum IndexState {
    Building,
    Online,
    Failed,
    Dropping,
}

/// `service.rs:304-323`: the wire-free job view.
struct IndexJobView {
    job_id: u32,
    kind: JobKind,
    index_id: u32,
    generation: u32,
    label: String,
    property: String,
    state: IndexJobState,
    error: Option<String>,
    progress: Option<u64>,
}

/// `service.rs:328-339`.
struct IndexDescriptorView {
    label: String,
    property: String,
    index_id: u32,
    generation: u32,
    state: IndexState,
}

/// `service.rs:344-351`.
struct SchemaView {
    labels: Vec<String>,
    relationship_types: Vec<String>,
    property_keys: Vec<String>,
}

/// `admin.rs:53-57`; grax-cli `administration.rs:59-64`: exhaustive and wildcard-free.
fn job_kind_to_wire(kind: JobKind) -> WireJobKind {
    match kind {
        JobKind::Create => WireJobKind::Create,
        JobKind::Drop => WireJobKind::Drop,
    }
}

/// `admin.rs:236-243`; grax-cli `administration.rs:31-38`.
fn index_state_to_wire(state: IndexState) -> WireIndexState {
    match state {
        IndexState::Building => WireIndexState::Building,
        IndexState::Online => WireIndexState::Online,
        IndexState::Failed => WireIndexState::Failed,
        IndexState::Dropping => WireIndexState::Dropping,
    }
}

/// `admin.rs:218-231`; grax-cli `administration.rs:69-82`: `progress` as a lossless decimal string.
fn index_job_to_wire(view: &IndexJobView) -> WireIndexJob {
    WireIndexJob {
        format_version: WIRE_VERSION,
        job_id: view.job_id,
        kind: job_kind_to_wire(view.kind),
        index_id: view.index_id,
        generation: view.generation,
        label: view.label.clone(),
        property: view.property.clone(),
        state: WireIndexJobState::from(view.state),
        error: view.error.clone(),
        progress: view.progress.map(|p| p.to_string()),
    }
}

/// `admin.rs:246-254`; grax-cli `administration.rs:46-52`.
fn descriptor_to_wire(view: &IndexDescriptorView) -> WireIndexDescriptor {
    WireIndexDescriptor {
        label: view.label.clone(),
        property: view.property.clone(),
        index_id: view.index_id,
        generation: view.generation,
        state: index_state_to_wire(view.state),
    }
}

/// `admin.rs:300-305`; `grpc.rs:1523-1528`; grax-cli `administration.rs:18-25`.
fn schema_to_wire(view: &SchemaView) -> WireSchemaResponse {
    WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: view.labels.clone(),
        relationship_types: view.relationship_types.clone(),
        property_keys: view.property_keys.clone(),
    }
}

/// `admin.rs:205-209`: the job, cap-encoded while its read is held.
fn get_index_job(state: &AppState, view: &IndexJobView) -> Result<Response, HttpAdapterError> {
    let wire = index_job_to_wire(view);
    let bytes = encode_buffered_json_value(&wire, state.max_response_bytes)
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(200, bytes))
}

/// `admin.rs:273-280`: `.iter().map(descriptor_to_wire).collect()` into the list.
fn get_indexes(
    state: &AppState,
    views: &[IndexDescriptorView],
) -> Result<Response, HttpAdapterError> {
    let indexes = views.iter().map(descriptor_to_wire).collect();
    let list = WireIndexList {
        format_version: WIRE_VERSION,
        indexes,
    };
    let bytes = encode_buffered_json_value(&list, state.max_response_bytes)
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(200, bytes))
}

/// `admin.rs:300-308`.
fn get_schema(state: &AppState, view: &SchemaView) -> Result<Response, HttpAdapterError> {
    let schema = schema_to_wire(view);
    let bytes = encode_buffered_json_value(&schema, state.max_response_bytes)
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(200, bytes))
}

/// `admin.rs:99-120`: the decoded request's fields are borrowed into a rigid statement chosen by a
/// by-value `WireJobKind` (`admin.rs:80`, `:91`).
fn index_ddl_statement(bytes: &[u8], kind: WireJobKind) -> Result<String, HttpAdapterError> {
    let req = decode_index_ddl_request(bytes).map_err(HttpAdapterError::Decode)?;
    assert!(!req.label.is_empty() && !req.property.is_empty());
    let statement = match kind {
        WireJobKind::Create => format!("CREATE INDEX ON :{}({})", req.label, req.property),
        WireJobKind::Drop => format!("DROP INDEX ON :{}({})", req.label, req.property),
    };
    Ok(statement)
}

/// `tests/phase5_gate.rs:432-440`: the request body, serialized as held.
fn ddl_request_body(label: &str, property: &str) -> String {
    to_json(&WireIndexDdlRequest {
        label: label.to_owned(),
        property: property.to_owned(),
        format_version: WIRE_VERSION,
    })
    .expect("encode index DDL request")
}

fn job_view() -> IndexJobView {
    IndexJobView {
        job_id: 42,
        kind: JobKind::Create,
        index_id: 7,
        generation: 3,
        label: "Person".to_owned(),
        property: "name".to_owned(),
        state: IndexJobState::Failed,
        error: Some("build failed: disk full".to_owned()),
        progress: Some(9_007_199_254_740_993),
    }
}

fn descriptor_views() -> Vec<IndexDescriptorView> {
    [
        IndexState::Building,
        IndexState::Online,
        IndexState::Failed,
        IndexState::Dropping,
    ]
    .into_iter()
    .zip(1..)
    .map(|(state, index_id)| IndexDescriptorView {
        label: "Person".to_owned(),
        property: format!("p{index_id}"),
        index_id,
        generation: 1,
        state,
    })
    .collect()
}

fn schema_view() -> SchemaView {
    SchemaView {
        labels: vec!["Person".to_owned(), "Company".to_owned()],
        relationship_types: vec!["KNOWS".to_owned()],
        property_keys: vec!["name".to_owned(), "age".to_owned()],
    }
}

#[test]
fn admin_mapping_shapes() {
    // admin.rs:315-327, :346-365: the maps are `assert_eq!`-pinned change detectors.
    for (native, wire) in [
        (JobKind::Create, WireJobKind::Create),
        (JobKind::Drop, WireJobKind::Drop),
    ] {
        assert_eq!(job_kind_to_wire(native), wire);
    }
    for (native, wire) in [
        (IndexState::Building, WireIndexState::Building),
        (IndexState::Online, WireIndexState::Online),
        (IndexState::Failed, WireIndexState::Failed),
        (IndexState::Dropping, WireIndexState::Dropping),
    ] {
        assert_eq!(index_state_to_wire(native), wire);
    }

    let response = get_index_job(&AMPLE, &job_view()).unwrap();
    let job = decode_index_job(&response.body).unwrap();
    assert_eq!(job, index_job_to_wire(&job_view()));
    assert_eq!(job.progress.as_deref(), Some("9007199254740993"));

    let views = descriptor_views();
    let list = decode_index_list(&get_indexes(&AMPLE, &views).unwrap().body).unwrap();
    assert_eq!(list.indexes.len(), 4);
    assert_eq!(list.indexes[3], descriptor_to_wire(&views[3]));

    let schema = decode_schema_response(&get_schema(&AMPLE, &schema_view()).unwrap().body).unwrap();
    assert_eq!(schema, schema_to_wire(&schema_view()));

    // A document over the response cap is the adapter's encode error.
    let tiny = AppState {
        max_response_bytes: 8,
        max_batch_bytes: AMPLE.max_batch_bytes,
    };
    assert!(matches!(
        get_schema(&tiny, &schema_view()),
        Err(HttpAdapterError::Encode(OVERFLOW))
    ));

    // admin.rs:99-120 over the tests/phase5_gate.rs:432-440 body.
    let body = ddl_request_body("Person", "name");
    assert_eq!(
        index_ddl_statement(body.as_bytes(), WireJobKind::Create).unwrap(),
        "CREATE INDEX ON :Person(name)"
    );
    assert_eq!(
        index_ddl_statement(body.as_bytes(), WireJobKind::Drop).unwrap(),
        "DROP INDEX ON :Person(name)"
    );
    assert!(matches!(
        index_ddl_statement(b"{ not json", WireJobKind::Create),
        Err(HttpAdapterError::Decode(WireError::Codec(_)))
    ));
}

// ---- grax-cli rendering and client ---------------------------------------------------------

/// grax-cli `administration.rs:87-101`.
fn render_schema(schema: &WireSchemaResponse) -> String {
    let mut out = String::new();
    render_named_section(&mut out, "Labels", &schema.labels);
    render_named_section(&mut out, "Relationship types", &schema.relationship_types);
    render_named_section(&mut out, "Property keys", &schema.property_keys);
    out.pop();
    out
}

fn render_named_section(out: &mut String, heading: &str, names: &[String]) {
    out.push_str(&format!("{heading} ({}):\n", names.len()));
    for name in names {
        out.push_str(&format!("  {name:?}\n"));
    }
}

/// grax-cli `administration.rs:104-111`: exhaustive and wildcard-free.
fn render_wire_index_state(state: WireIndexState) -> &'static str {
    match state {
        WireIndexState::Building => "BUILDING",
        WireIndexState::Online => "ONLINE",
        WireIndexState::Failed => "FAILED",
        WireIndexState::Dropping => "DROPPING",
    }
}

/// grax-cli `administration.rs:116-130`: `descriptor.state` is a `Copy` read through `&`.
fn render_indexes(indexes: &WireIndexList) -> String {
    let mut out = format!("Indexes ({}):\n", indexes.indexes.len());
    for descriptor in &indexes.indexes {
        out.push_str(&format!(
            "  label={:?} property={:?} index_id={} generation={} state={}\n",
            descriptor.label,
            descriptor.property,
            descriptor.index_id,
            descriptor.generation,
            render_wire_index_state(descriptor.state),
        ));
    }
    out.pop();
    out
}

/// grax-cli `administration.rs:132-137`.
fn render_wire_job_kind(kind: WireJobKind) -> &'static str {
    match kind {
        WireJobKind::Create => "CREATE",
        WireJobKind::Drop => "DROP",
    }
}

/// grax-cli `administration.rs:145-152` (the W2 enum, needed by the job renderer).
fn render_index_job_state(state: WireIndexJobState) -> &'static str {
    match state {
        WireIndexJobState::Building => "BUILDING",
        WireIndexJobState::Online => "ONLINE",
        WireIndexJobState::Failed => "FAILED",
        WireIndexJobState::Cancelled => "CANCELLED",
        WireIndexJobState::Dropping => "DROPPING",
        WireIndexJobState::Removed => "REMOVED",
    }
}

/// grax-cli `administration.rs:160-180`: `kind`/`state` read by value through `&`, the optionals
/// through `as_deref`.
fn render_index_job(job: &WireIndexJob) -> String {
    format!(
        "Job {}: kind={} index_id={} generation={} label={:?} property={:?} state={} \
         progress={} error={}",
        job.job_id,
        render_wire_job_kind(job.kind),
        job.index_id,
        job.generation,
        job.label,
        job.property,
        render_index_job_state(job.state),
        job.progress.as_deref().unwrap_or("<none>"),
        job.error
            .as_deref()
            .map(|e| format!("{e:?}"))
            .unwrap_or_else(|| "<none>".to_string()),
    )
}

/// grax-cli `remote_backend.rs:1916-1925` (the `ServerFailure` arm needs W5's
/// `consume_json_failure` and is elided).
#[derive(Debug, PartialEq)]
enum AdminClassification<T> {
    Success(T),
    Malformed(String),
}

/// grax-cli `remote_backend.rs:1927-1946`: each decoder is passed as a fn item.
fn classify_admin_response<T>(
    status: u16,
    body: &[u8],
    decode: impl FnOnce(&[u8]) -> Result<T, grax_wire::WireError>,
) -> AdminClassification<T> {
    if (200..300).contains(&status) {
        match decode(body) {
            Ok(value) => AdminClassification::Success(value),
            Err(error) => AdminClassification::Malformed(error.to_string()),
        }
    } else {
        AdminClassification::Malformed(format!("status {status}"))
    }
}

#[derive(Debug, PartialEq)]
enum BackendError {
    Remote(String),
}

/// grax-cli `remote_backend.rs:2225-2240`: `Success` becomes `Some`.
fn remote_index_job(status: u16, body: &[u8]) -> Result<Option<WireIndexJob>, BackendError> {
    match classify_admin_response(status, body, grax_wire::decode_index_job) {
        AdminClassification::Success(job) => Ok(Some(job)),
        AdminClassification::Malformed(reason) => Err(BackendError::Remote(reason)),
    }
}

/// grax-cli `embedded_backend.rs:298-301`: `admin.value().as_ref().map(index_job_to_wire)`.
fn embedded_index_job(value: &Option<IndexJobView>) -> Option<WireIndexJob> {
    value.as_ref().map(index_job_to_wire)
}

#[test]
fn admin_rendering_shapes() {
    let schema = schema_to_wire(&schema_view());
    assert_eq!(
        render_schema(&schema),
        "Labels (2):\n  \"Person\"\n  \"Company\"\nRelationship types (1):\n  \"KNOWS\"\n\
         Property keys (2):\n  \"name\"\n  \"age\""
    );
    let list = WireIndexList {
        format_version: WIRE_VERSION,
        indexes: descriptor_views().iter().map(descriptor_to_wire).collect(),
    };
    let rendered = render_indexes(&list);
    assert!(rendered.starts_with("Indexes (4):\n"));
    assert!(rendered.ends_with("state=DROPPING"));
    let job = index_job_to_wire(&job_view());
    assert_eq!(
        render_index_job(&job),
        "Job 42: kind=CREATE index_id=7 generation=3 label=\"Person\" property=\"name\" \
         state=FAILED progress=9007199254740993 error=\"build failed: disk full\""
    );
    let quiet = WireIndexJob {
        kind: WireJobKind::Drop,
        error: None,
        progress: None,
        ..job
    };
    assert!(render_index_job(&quiet).ends_with("progress=<none> error=<none>"));
}

#[test]
fn admin_client_shapes() {
    // grax-cli remote_backend.rs:9307-9325; tests/remote_full_surface.rs:583-588.
    let schema = WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: vec!["Person".to_string(), "Company".to_string()],
        relationship_types: vec!["KNOWS".to_string()],
        property_keys: vec!["name".to_string(), "age".to_string()],
    };
    let body = serde_json::to_vec(&schema).expect("encode response");
    assert!(matches!(
        classify_admin_response(200, b"not json", grax_wire::decode_schema_response),
        AdminClassification::Malformed(_)
    ));
    assert_eq!(
        classify_admin_response(200, &body, grax_wire::decode_schema_response),
        AdminClassification::Success(schema)
    );

    // grax-cli tests/remote_full_surface.rs:589-598 (`remote_backend.rs:9357-9389` repeats it
    // for every state, which `descriptor_views` covers through the server map).
    let indexes = WireIndexList {
        format_version: WireVersion::CURRENT,
        indexes: vec![WireIndexDescriptor {
            label: "Person".to_string(),
            property: "name".to_string(),
            index_id: 1,
            generation: 1,
            state: WireIndexState::Online,
        }],
    };
    let body = serde_json::to_vec(&indexes).expect("encode response");
    assert_eq!(
        classify_admin_response(200, &body, grax_wire::decode_index_list),
        AdminClassification::Success(indexes)
    );

    // grax-cli remote_backend.rs:9416-9435; tests/remote_full_surface.rs:599-610.
    let index_job = WireIndexJob {
        format_version: WireVersion::CURRENT,
        job_id: 42,
        kind: WireJobKind::Create,
        index_id: 7,
        generation: 3,
        label: "Person".to_string(),
        property: "name".to_string(),
        state: WireIndexJobState::Failed,
        error: Some("build failed: disk full".to_string()),
        progress: Some("123456789012345".to_string()),
    };
    let body = serde_json::to_vec(&index_job).expect("encode index job");
    assert!(matches!(
        remote_index_job(200, b"{}"),
        Err(BackendError::Remote(_))
    ));
    assert_eq!(
        remote_index_job(404, &body),
        Err(BackendError::Remote("status 404".to_owned()))
    );
    assert_eq!(remote_index_job(200, &body), Ok(Some(index_job)));

    // grax-cli embedded_backend.rs:298-301.
    assert_eq!(
        embedded_index_job(&Some(job_view())),
        Some(index_job_to_wire(&job_view()))
    );
    assert_eq!(embedded_index_job(&None), None);
}

// ---- grax-server gate reads ----------------------------------------------------------------

/// `tests/phase5_gate.rs:498-505` (and `decode_list`/`decode_schema`, `:523-540`): the error is
/// rendered with `{e:?}`.
fn decode_job(bytes: &[u8]) -> WireIndexJob {
    decode_index_job(bytes).unwrap_or_else(|e| {
        panic!(
            "expected a decodable WireIndexJob, got error {e:?} for body {:?}",
            String::from_utf8_lossy(bytes)
        )
    })
}

/// grax-storage `JobStatus`, the durable record's state (`tests/phase5_gate.rs:9226-9235`).
#[derive(Clone, Copy)]
enum JobStatus {
    Building,
    Online,
    Failed,
    Cancelled,
    Dropping,
    Removed,
}

/// `tests/phase5_gate.rs:9226-9235`: the test-local wire spelling of a durable status.
fn expect_wire_state(status: JobStatus) -> WireIndexJobState {
    match status {
        JobStatus::Building => WireIndexJobState::Building,
        JobStatus::Online => WireIndexJobState::Online,
        JobStatus::Failed => WireIndexJobState::Failed,
        JobStatus::Cancelled => WireIndexJobState::Cancelled,
        JobStatus::Dropping => WireIndexJobState::Dropping,
        JobStatus::Removed => WireIndexJobState::Removed,
    }
}

/// The durable record's fields the gate compares (`tests/phase5_gate.rs:9238-9258`).
struct JobRecord {
    index_id: u32,
    generation: u32,
    kind: JobKind,
    status: JobStatus,
    error: Option<String>,
    progress: Option<u64>,
}

/// `tests/phase5_gate.rs:9237-9258`: every field of the wire job against the durable record.
fn assert_wire_matches_record(
    wire: &WireIndexJob,
    job_id: u32,
    record: &JobRecord,
    label: &str,
    property: &str,
) {
    assert_eq!(wire.job_id, job_id, "job_id");
    assert_eq!(wire.index_id, record.index_id, "index_id");
    assert_eq!(wire.generation, record.generation, "generation");
    assert_eq!(wire.kind, job_kind_to_wire(record.kind), "kind");
    assert_eq!(wire.state, expect_wire_state(record.status), "state");
    assert_eq!(wire.label, label, "label");
    assert_eq!(wire.property, property, "property");
    assert_eq!(wire.error, record.error, "error");
    assert_eq!(
        wire.progress,
        record.progress.map(|p| p.to_string()),
        "progress (lossless decimal)"
    );
}

#[test]
fn admin_gate_read_shapes() {
    let job = decode_job(&get_index_job(&AMPLE, &job_view()).unwrap().body);
    // tests/phase5_gate.rs:9098-9104, :9171.
    assert_eq!(job.kind, WireJobKind::Create);
    assert_eq!(job.label, "Person");
    assert!(job.progress.is_some());
    assert!(job.error.is_some());
    let view = job_view();
    let record = JobRecord {
        index_id: view.index_id,
        generation: view.generation,
        kind: view.kind,
        status: JobStatus::Failed,
        error: view.error.clone(),
        progress: view.progress,
    };
    assert_wire_matches_record(&job, view.job_id, &record, "Person", "name");
    for status in [
        JobStatus::Building,
        JobStatus::Online,
        JobStatus::Cancelled,
        JobStatus::Dropping,
        JobStatus::Removed,
    ] {
        assert_ne!(expect_wire_state(status), job.state);
    }

    // tests/phase5_gate.rs:9997-10011, :10068-10077.
    let list = decode_index_list(&get_indexes(&AMPLE, &descriptor_views()).unwrap().body).unwrap();
    let ordered: Vec<(&str, &str)> = list
        .indexes
        .iter()
        .map(|d| (d.label.as_str(), d.property.as_str()))
        .collect();
    assert_eq!(ordered[0], ("Person", "p1"));
    assert!(!list
        .indexes
        .iter()
        .all(|d| d.state == WireIndexState::Online));

    // tests/phase5_gate.rs:9982-9991: `Vec<String>` against `Vec<&str>`.
    let schema = decode_schema_response(&get_schema(&AMPLE, &schema_view()).unwrap().body).unwrap();
    assert_eq!(schema.labels, vec!["Person", "Company"]);
    assert_eq!(schema.relationship_types, vec!["KNOWS"]);
    assert_eq!(schema.property_keys, vec!["name", "age"]);
}

// ---- capabilities --------------------------------------------------------------------------

/// `capabilities.rs:19-24`.
const MAX_HEALTH_CAPABILITY_ENTRIES: usize = MAX_CAPABILITY_ENTRIES;
const MAX_HEALTH_CAPABILITY_ENCODED_BYTES: usize = 32 * 1024;
const MAX_HEALTH_RESPONSE_ENCODED_BYTES: usize = MAX_HEALTH_CAPABILITY_ENCODED_BYTES + 2048;

/// The S3a baseline, in the `(id, metadata)` table shape of `tests/phase5_gate.rs:143-168`
/// (`capabilities.rs:26-60` holds the same facts as `CapabilityFact` constants).
const S3A_FACTS: &[(&str, &[(&str, &str)])] = &[
    (
        "cap.v2.buffered_terminal",
        &[("grammar", "terminal-envelope")],
    ),
    (
        "cap.v2.deadline_policy",
        &[("policy", "server-default-and-maximum")],
    ),
    (
        "cap.v2.owner_cancel",
        &[("semantics", "owner-effect-idempotent")],
    ),
    (
        "cap.v2.query_handle",
        &[
            ("entropy", "128-bit-csprng"),
            ("producer", "client"),
            ("server_validation", "canonical-form-only"),
        ],
    ),
    (
        "cap.v2.streaming_terminal",
        &[("grammar", "header-rows-terminal")],
    ),
    ("cap.v2.wire_format", &[("version", "3")]),
];

/// `capabilities.rs:62-67`: one borrowed contribution.
#[derive(Clone, Copy)]
struct CapabilityFact<'a> {
    id: &'a str,
    metadata: &'a [(&'a str, &'a str)],
}

fn s3a_facts() -> Vec<CapabilityFact<'static>> {
    S3A_FACTS
        .iter()
        .map(|&(id, metadata)| CapabilityFact { id, metadata })
        .collect()
}

/// `capabilities.rs:69-78`, `:96-107`: content-free failure codes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum FailureCode {
    InvalidIdentifier,
    InvalidMetadata,
    DuplicateIdentifier,
    ConflictingIdentifier,
    EntryCountExceeded,
    EncodedBytesExceeded,
}

impl FailureCode {
    fn error_code(self) -> ErrorCode {
        match self {
            Self::EncodedBytesExceeded => ErrorCode::ResponseBufferOverflow,
            Self::InvalidIdentifier
            | Self::InvalidMetadata
            | Self::DuplicateIdentifier
            | Self::ConflictingIdentifier
            | Self::EntryCountExceeded => ErrorCode::InternalError,
        }
    }
}

/// `capabilities.rs:110-114`: the consumer derives over the advertisement.
#[derive(Clone, Debug, PartialEq)]
struct CapabilitySnapshot {
    advertisement: WireCapabilityAdvertisement,
}

impl CapabilitySnapshot {
    /// `capabilities.rs:117-123`.
    fn from_facts(facts: &[CapabilityFact<'_>]) -> CapabilitySnapshotState {
        match Self::try_from_facts(facts) {
            Ok(snapshot) => CapabilitySnapshotState::Ready(snapshot),
            Err(code) => CapabilitySnapshotState::Failed(code),
        }
    }

    /// `capabilities.rs:125-145`.
    fn try_from_facts(facts: &[CapabilityFact<'_>]) -> Result<Self, FailureCode> {
        let mut entries = Vec::with_capacity(facts.len());
        for fact in facts {
            let id =
                WireCapabilityId::parse(fact.id).map_err(|_| FailureCode::InvalidIdentifier)?;
            let mut reserved = BTreeMap::new();
            for (key, value) in fact.metadata {
                if reserved
                    .insert((*key).to_owned(), (*value).to_owned())
                    .is_some()
                {
                    return Err(FailureCode::InvalidMetadata);
                }
            }
            let metadata =
                WireCapabilityMetadata::new(reserved).map_err(|_| FailureCode::InvalidMetadata)?;
            entries.push(WireCapabilityEntry { id, metadata });
        }
        Self::try_from_entries(entries)
    }

    /// `capabilities.rs:149-187`: the S3a baseline plus the query-owned grax-core matrix.
    fn from_production_facts(matrix: &CoreCapabilitySnapshot) -> CapabilitySnapshotState {
        let baseline = match Self::from_facts(&s3a_facts()) {
            CapabilitySnapshotState::Ready(snapshot) => snapshot,
            CapabilitySnapshotState::Failed(code) => return CapabilitySnapshotState::Failed(code),
        };
        let mut entries = baseline.advertisement().entries().to_vec();
        entries.reserve(matrix.entries().len());
        for entry in matrix.entries() {
            let id = match WireCapabilityId::parse(entry.id().as_str()) {
                Ok(id) => id,
                Err(_) => return CapabilitySnapshotState::Failed(FailureCode::InvalidIdentifier),
            };
            let metadata = match WireCapabilityMetadata::new(entry.metadata().entries().clone()) {
                Ok(metadata) => metadata,
                Err(_) => return CapabilitySnapshotState::Failed(FailureCode::InvalidMetadata),
            };
            entries.push(WireCapabilityEntry { id, metadata });
        }
        match Self::try_from_entries(entries) {
            Ok(snapshot) => CapabilitySnapshotState::Ready(snapshot),
            Err(code) => CapabilitySnapshotState::Failed(code),
        }
    }

    /// `capabilities.rs:189-228`, verbatim except the protobuf length (W4).
    fn try_from_entries(mut entries: Vec<WireCapabilityEntry>) -> Result<Self, FailureCode> {
        if entries.len() > MAX_HEALTH_CAPABILITY_ENTRIES {
            return Err(FailureCode::EntryCountExceeded);
        }

        entries.sort_by(|left, right| left.id.cmp(&right.id));
        let mut group_start = 0;
        while group_start < entries.len() {
            let mut group_end = group_start + 1;
            while group_end < entries.len() && entries[group_end].id == entries[group_start].id {
                group_end += 1;
            }
            if group_end - group_start > 1 {
                let first_metadata = &entries[group_start].metadata;
                let has_conflict = entries[group_start + 1..group_end]
                    .iter()
                    .any(|entry| &entry.metadata != first_metadata);
                return Err(if has_conflict {
                    FailureCode::ConflictingIdentifier
                } else {
                    FailureCode::DuplicateIdentifier
                });
            }
            group_start = group_end;
        }

        let advertisement = WireCapabilityAdvertisement::new(entries)
            .map_err(|_| FailureCode::EntryCountExceeded)?;
        if encoded_length(&advertisement)? > MAX_HEALTH_CAPABILITY_ENCODED_BYTES {
            return Err(FailureCode::EncodedBytesExceeded);
        }

        Ok(Self { advertisement })
    }

    /// `capabilities.rs:231-233`.
    fn advertisement(&self) -> &WireCapabilityAdvertisement {
        &self.advertisement
    }
}

/// `capabilities.rs:235-243`, the JSON half.
fn encoded_length(advertisement: &WireCapabilityAdvertisement) -> Result<usize, FailureCode> {
    Ok(to_json(advertisement)
        .map_err(|_| FailureCode::InvalidMetadata)?
        .len())
}

/// `capabilities.rs:245-261`.
#[derive(Clone, Debug, PartialEq)]
enum CapabilitySnapshotState {
    Ready(CapabilitySnapshot),
    Failed(FailureCode),
}

impl CapabilitySnapshotState {
    fn advertisement(&self) -> Result<&WireCapabilityAdvertisement, ErrorCode> {
        match self {
            Self::Ready(snapshot) => Ok(snapshot.advertisement()),
            Self::Failed(code) => Err(code.error_code()),
        }
    }
}

/// `capabilities.rs:263-266`: built once and shared behind an `Arc`.
fn production_capability_snapshot_state(
    matrix: &CoreCapabilitySnapshot,
) -> Arc<CapabilitySnapshotState> {
    Arc::new(CapabilitySnapshot::from_production_facts(matrix))
}

/// A stand-in for grax-query's `production_capability_matrix()` (a grax-core snapshot).
fn query_matrix() -> CoreCapabilitySnapshot {
    let entry = |id: &str, metadata: &[(&str, &str)]| {
        CapabilityEntry::new(
            CapabilityId::parse(id).unwrap(),
            CapabilityMetadata::new(
                metadata
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned())),
            )
            .unwrap(),
        )
    };
    CoreCapabilitySnapshot::new(vec![
        entry(
            "cap.query.subset",
            &[("source_shapes", "parameter"), ("status", "supported")],
        ),
        entry(
            "cap.query.limits",
            &[("max_rows", "100"), ("status", "supported")],
        ),
    ])
    .unwrap()
}

/// `tests/phase5_gate.rs:142-199`: the baseline and the matrix, sorted, then `new`.
fn expected_live_capabilities(matrix: &CoreCapabilitySnapshot) -> WireCapabilityAdvertisement {
    let mut entries = S3A_FACTS
        .iter()
        .map(|(id, metadata)| WireCapabilityEntry {
            id: WireCapabilityId::parse(id).expect("valid baseline capability id"),
            metadata: WireCapabilityMetadata::new(
                metadata
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                    .collect(),
            )
            .expect("valid baseline capability metadata"),
        })
        .collect::<Vec<_>>();
    entries.extend(matrix.entries().iter().map(|entry| {
        WireCapabilityEntry {
            id: WireCapabilityId::parse(entry.id().as_str())
                .expect("query capability id fits wire carrier"),
            metadata: WireCapabilityMetadata::new(entry.metadata().entries().clone())
                .expect("query capability metadata fits wire carrier"),
        }
    }));
    entries.sort_by(|left, right| left.id.cmp(&right.id));

    WireCapabilityAdvertisement::new(entries).expect("valid baseline capability advertisement")
}

fn ready(state: CapabilitySnapshotState) -> CapabilitySnapshot {
    match state {
        CapabilitySnapshotState::Ready(snapshot) => snapshot,
        CapabilitySnapshotState::Failed(code) => panic!("unexpected failure: {code:?}"),
    }
}

#[test]
fn capability_snapshot_shapes() {
    // capabilities.rs:303-320: contribution order does not matter.
    let alpha = CapabilityFact {
        id: "cap.alpha",
        metadata: &[],
    };
    let beta = CapabilityFact {
        id: "cap.beta",
        metadata: &[("k", "v")],
    };
    let forward = ready(CapabilitySnapshot::from_facts(&[alpha, beta]));
    let reverse = ready(CapabilitySnapshot::from_facts(&[beta, alpha]));
    assert_eq!(forward, reverse);
    assert_eq!(
        forward.advertisement().entries()[0].id.as_str(),
        "cap.alpha"
    );

    // capabilities.rs:283-301: the JSON round trip; an empty snapshot has no entries.
    let json = to_json(forward.advertisement()).expect("encode JSON");
    let decoded: WireCapabilityAdvertisement = from_json(&json).expect("decode JSON");
    assert_eq!(&decoded, forward.advertisement());
    assert!(ready(CapabilitySnapshot::from_facts(&[]))
        .advertisement()
        .entries()
        .is_empty());

    // capabilities.rs:190-217: duplicate, conflicting and invalid contributions.
    let conflicting = CapabilityFact {
        id: "cap.beta",
        metadata: &[("k", "other")],
    };
    let bad_id = CapabilityFact {
        id: "bad/id",
        metadata: &[],
    };
    for (facts, code) in [
        (vec![beta, alpha, beta], FailureCode::DuplicateIdentifier),
        (vec![beta, conflicting], FailureCode::ConflictingIdentifier),
        (vec![bad_id], FailureCode::InvalidIdentifier),
    ] {
        assert_eq!(
            CapabilitySnapshot::from_facts(&facts),
            CapabilitySnapshotState::Failed(code)
        );
    }

    // capabilities.rs:458-490: the boundaries, built from the re-exported constants.
    let ids = (0..=MAX_HEALTH_CAPABILITY_ENTRIES)
        .map(|index| format!("cap.boundary.{index:03}"))
        .collect::<Vec<_>>();
    let too_many = ids
        .iter()
        .map(|id| CapabilityFact { id, metadata: &[] })
        .collect::<Vec<_>>();
    assert_eq!(
        CapabilitySnapshot::from_facts(&too_many),
        CapabilitySnapshotState::Failed(FailureCode::EntryCountExceeded)
    );
    assert!(matches!(
        CapabilitySnapshot::from_facts(&too_many[1..]),
        CapabilitySnapshotState::Ready(_)
    ));
    let max_id = "i".repeat(MAX_CAPABILITY_ID_BYTES);
    let max_key = "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES);
    let max_value = "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES);
    let exact_metadata = [(max_key.as_str(), max_value.as_str())];
    assert!(matches!(
        CapabilitySnapshot::from_facts(&[CapabilityFact {
            id: &max_id,
            metadata: &exact_metadata,
        }]),
        CapabilitySnapshotState::Ready(_)
    ));
    let too_many_metadata_owned = (0..=MAX_CAPABILITY_METADATA_ENTRIES)
        .map(|index| (format!("key{index}"), String::new()))
        .collect::<Vec<_>>();
    let too_many_metadata = too_many_metadata_owned
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        CapabilitySnapshot::from_facts(&[CapabilityFact {
            id: "cap.metadata_over",
            metadata: &too_many_metadata,
        }]),
        CapabilitySnapshotState::Failed(FailureCode::InvalidMetadata)
    );
    let measured = encoded_length(forward.advertisement()).unwrap();
    assert!(measured < MAX_HEALTH_CAPABILITY_ENCODED_BYTES);
}

#[test]
fn capability_read_shapes() {
    let matrix = query_matrix();
    let state = production_capability_snapshot_state(&matrix);
    // capabilities.rs:529-560.
    let CapabilitySnapshotState::Ready(snapshot) = state.as_ref() else {
        panic!("the production snapshot is valid");
    };
    let entries = snapshot.advertisement().entries();
    let ids = entries
        .iter()
        .map(|entry| entry.id.as_str())
        .collect::<Vec<_>>();
    let mut expected_ids = matrix
        .entries()
        .iter()
        .map(|entry| entry.id().as_str())
        .chain(S3A_FACTS.iter().map(|(id, _)| *id))
        .collect::<Vec<_>>();
    expected_ids.sort_unstable();
    assert_eq!(ids, expected_ids);
    for expected in matrix.entries() {
        let advertised = entries
            .iter()
            .find(|entry| entry.id.as_str() == expected.id().as_str())
            .expect("every query-owned row is advertised");
        assert_eq!(
            advertised.metadata.reserved(),
            expected.metadata().entries()
        );
    }

    // capabilities.rs:562-591: single metadata values.
    let by_id = |id: &str| {
        entries
            .iter()
            .find(|entry| entry.id.as_str() == id)
            .expect("baseline entry remains present")
    };
    assert_eq!(
        by_id("cap.v2.wire_format")
            .metadata
            .reserved()
            .get("version")
            .map(String::as_str),
        Some("3")
    );

    // capabilities.rs:620-640: every metadata pair, by reference.
    let mut pairs = 0;
    for entry in entries {
        for (key, value) in entry.metadata.reserved() {
            assert!(!key.is_empty() && !value.is_empty());
            pairs += 1;
        }
    }
    assert_eq!(pairs, 12);

    // tests/phase5_gate.rs:4683-4687, :11585: the gate's own reconstruction is equal.
    assert_eq!(
        &expected_live_capabilities(&matrix),
        snapshot.advertisement()
    );
    // tests/phase5_gate.rs:11651-11656.
    let advertised_ids = entries
        .iter()
        .map(|entry| entry.id.as_str())
        .collect::<BTreeSet<_>>();
    assert!(advertised_ids.contains("cap.query.limits"));
}

fn assert_send_sync<T: Send + Sync>() {}

/// N5: the advertisement lives in the service's `Arc<CapabilitySnapshotState>`
/// (`capabilities.rs:264`; `service.rs:494`), shared by the HTTP and gRPC handlers.
#[test]
fn advertisement_is_send_sync() {
    assert_send_sync::<WireCapabilityAdvertisement>();
    let state = production_capability_snapshot_state(&query_matrix());
    let shared = Arc::clone(&state);
    let count = std::thread::spawn(move || shared.advertisement().map(|a| a.entries().len()))
        .join()
        .expect("read from another thread");
    assert_eq!(count, Ok(8));
}

// ---- health --------------------------------------------------------------------------------

/// `service.rs:62-75`.
#[derive(Clone, Copy, Debug)]
enum ServiceState {
    Running,
    Draining,
    Stopping,
    Stopped,
    Failed,
}

/// `admin.rs:63-70`: the one shared, wildcard-free projection both transports call.
fn health_service_state_to_wire(state: ServiceState) -> WireServiceState {
    match state {
        ServiceState::Running => WireServiceState::Running,
        ServiceState::Draining => WireServiceState::Draining,
        ServiceState::Stopping => WireServiceState::Stopping,
        ServiceState::Stopped => WireServiceState::Stopped,
        ServiceState::Failed => WireServiceState::Failed,
    }
}

/// The `ExecutionService` readings the health literals take (`usize` gauges cast `as u64`).
struct Service {
    state: ServiceState,
    active_reads: usize,
    active_writes: usize,
    read_queue_depth: usize,
    reserved_bytes: usize,
    scheduler_id: u64,
    config_fingerprint: u64,
    capability_snapshot_state: Arc<CapabilitySnapshotState>,
    identity: BuildIdentity,
    storage_health: WireStorageHealth,
    memory_pressure: WireMemoryPressure,
    readiness: WireReadiness,
    reasons: Vec<WireReadinessReason>,
    generation: u64,
    holds: Vec<WireReadinessHold>,
}

/// The members of a health answer's storage block, as a reader takes them.
const _: fn(&WireStorageHealth) = |health| {
    let _ = (health.observed_state, health.background_errors);
    let _ = health.observed_age_ms.is_some();
};

/// The members of a held condition, as a reader takes them and as an adapter gives them.
const _: fn(&WireReadinessHold) -> WireReadinessHold = |hold| WireReadinessHold {
    reason: hold.reason,
    condition_observed: hold.condition_observed,
    remaining_ms: hold.remaining_ms,
};

/// `grax::build_identity()`, the engine already spelled.
struct BuildIdentity {
    storage_engine: &'static str,
    schema_version: u32,
    build_version: &'static str,
}

impl Service {
    /// `service.rs:2078`.
    fn capability_snapshot_state(&self) -> &Arc<CapabilitySnapshotState> {
        &self.capability_snapshot_state
    }
}

fn service(matrix: &CoreCapabilitySnapshot) -> Service {
    Service {
        state: ServiceState::Running,
        active_reads: 1,
        active_writes: 2,
        read_queue_depth: 3,
        reserved_bytes: 4096,
        scheduler_id: u64::MAX,
        config_fingerprint: 12_833_570_212_886_165_854,
        capability_snapshot_state: production_capability_snapshot_state(matrix),
        identity: BuildIdentity {
            storage_engine: "e",
            schema_version: 1,
            build_version: "v",
        },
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

/// `http.rs:722-748`: a failed snapshot is a typed error; the body is encoded beneath the health
/// ceiling, not `max_response_bytes`.
fn health_response(svc: &Service) -> Result<Response, HttpAdapterError> {
    let capabilities = match svc.capability_snapshot_state().as_ref() {
        CapabilitySnapshotState::Ready(snapshot) => snapshot.advertisement().clone(),
        CapabilitySnapshotState::Failed(code) => {
            return Err(HttpAdapterError::Capability(*code));
        }
    };
    let health = WireHealthResponse {
        format_version: WIRE_VERSION,
        state: health_service_state_to_wire(svc.state),
        active_reads: svc.active_reads as u64,
        active_writes: svc.active_writes as u64,
        read_queue_depth: svc.read_queue_depth as u64,
        reserved_bytes: svc.reserved_bytes as u64,
        scheduler_id: svc.scheduler_id,
        config_fingerprint: svc.config_fingerprint,
        capabilities,
        storage_engine: svc.identity.storage_engine.to_owned(),
        schema_version: svc.identity.schema_version,
        build_version: svc.identity.build_version.to_owned(),
        storage_health: svc.storage_health,
        memory_pressure: svc.memory_pressure,
        readiness: svc.readiness,
        reasons: svc.reasons.clone(),
        generation: svc.generation,
        holds: svc.holds.clone(),
    };
    let body = encode_buffered_json_value(&health, MAX_HEALTH_RESPONSE_ENCODED_BYTES)
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(200, body))
}

/// `grpc.rs:1549-1565`: the same literal, before the protobuf conversion (W4).
fn grpc_health_response(svc: &Service) -> Result<WireHealthResponse, ErrorCode> {
    let capabilities = svc.capability_snapshot_state().advertisement()?.clone();
    Ok(WireHealthResponse {
        format_version: WIRE_VERSION,
        state: health_service_state_to_wire(svc.state),
        active_reads: svc.active_reads as u64,
        active_writes: svc.active_writes as u64,
        read_queue_depth: svc.read_queue_depth as u64,
        reserved_bytes: svc.reserved_bytes as u64,
        scheduler_id: svc.scheduler_id,
        config_fingerprint: svc.config_fingerprint,
        capabilities,
        storage_engine: svc.identity.storage_engine.to_owned(),
        schema_version: svc.identity.schema_version,
        build_version: svc.identity.build_version.to_owned(),
        storage_health: svc.storage_health,
        memory_pressure: svc.memory_pressure,
        readiness: svc.readiness,
        reasons: svc.reasons.clone(),
        generation: svc.generation,
        holds: svc.holds.clone(),
    })
}

/// `grpc.rs:4003-4028`: decode through the lax path, check the version, move the state out.
fn http_health_state(svc: &Service) -> WireServiceState {
    let bytes = health_response(svc).expect("health is 200").body;
    let health: WireHealthResponse =
        from_json(std::str::from_utf8(&bytes).expect("utf8 /health body"))
            .expect("decode /health response");
    assert_eq!(
        health.format_version, WIRE_VERSION,
        "HTTP health format version"
    );
    health.state
}

#[test]
fn health_shapes() {
    let matrix = query_matrix();
    let mut svc = service(&matrix);

    // src/phase5_gate.rs:181-206.
    let http_bytes = health_response(&svc).unwrap().body;
    assert!(http_bytes.len() > MIN_RESPONSE_BYTES);
    assert!(http_bytes.len() <= MAX_HEALTH_RESPONSE_ENCODED_BYTES);
    let http_health = decode_health_response(&http_bytes).expect("decode HTTP health");
    let grpc_health = grpc_health_response(&svc).expect("gRPC health succeeds");
    assert_eq!(http_health, grpc_health);
    assert_eq!(http_health.capabilities.format_version, WIRE_VERSION);
    assert_eq!(
        &http_health.capabilities,
        svc.capability_snapshot_state()
            .advertisement()
            .expect("valid production capability snapshot")
    );

    // tests/phase5_gate.rs:4651-4690, :6618-6629: the counters and the advertisement.
    let health: WireHealthResponse =
        from_json(std::str::from_utf8(&http_bytes).expect("valid utf8"))
            .expect("decode WireHealthResponse");
    assert_eq!(health.format_version, WireVersion::CURRENT);
    assert_eq!(health.state, WireServiceState::Running);
    assert_eq!(health.reserved_bytes, svc.reserved_bytes as u64);
    assert_eq!(health.scheduler_id, svc.scheduler_id);
    assert_eq!(health.config_fingerprint, svc.config_fingerprint);
    assert_eq!(grpc_health.active_reads, http_health.active_reads);
    assert_eq!(grpc_health.active_writes, http_health.active_writes);
    assert_eq!(grpc_health.read_queue_depth, http_health.read_queue_depth);
    assert_eq!(health.capabilities, expected_live_capabilities(&matrix));

    // tests/phase5_fixture_corpus.rs:291-295.
    assert!(!http_health.capabilities.entries().is_empty());

    // admin.rs:331-343; tests/phase5_gate.rs:335-357: every state, observed by value.
    for (native, expected_wire) in [
        (ServiceState::Running, WireServiceState::Running),
        (ServiceState::Draining, WireServiceState::Draining),
        (ServiceState::Stopping, WireServiceState::Stopping),
        (ServiceState::Stopped, WireServiceState::Stopped),
        (ServiceState::Failed, WireServiceState::Failed),
    ] {
        assert_eq!(health_service_state_to_wire(native), expected_wire);
        svc.state = native;
        let observed_wire = http_health_state(&svc);
        assert_eq!(observed_wire, expected_wire);
    }

    // src/phase5_gate.rs:225-260: a failed snapshot crosses neither transport.
    svc.capability_snapshot_state = Arc::new(CapabilitySnapshotState::Failed(
        FailureCode::EncodedBytesExceeded,
    ));
    assert!(matches!(
        health_response(&svc),
        Err(HttpAdapterError::Capability(
            FailureCode::EncodedBytesExceeded
        ))
    ));
    assert_eq!(
        grpc_health_response(&svc),
        Err(ErrorCode::ResponseBufferOverflow)
    );
}

// ---- signatures ----------------------------------------------------------------------------

/// `http.rs:1109-1116`: the six arguments, in order.
type StartWithCellCap = fn(
    usize,
    usize,
    WireVersion,
    Option<WireQueryHandle>,
    Option<WireEffectiveDeadline>,
    &[String],
) -> Result<BufferedRowsWriter, WireError>;

#[test]
fn framing_admin_signatures() {
    // The exact signatures the consumers call. Intentionally stricter than the consumers need:
    // these pins are change detectors.
    let _: fn(&[u8]) -> Result<WireIndexDdlRequest, WireError> = decode_index_ddl_request;
    let _: fn(&[u8]) -> Result<WireIndexJob, WireError> = decode_index_job;
    let _: fn(&[u8]) -> Result<WireIndexList, WireError> = decode_index_list;
    let _: fn(&[u8]) -> Result<WireSchemaResponse, WireError> = decode_schema_response;
    let _: fn(&WireResponse, usize) -> Result<Vec<u8>, WireError> = encode_buffered_json;
    let _: fn(&WireTerminalEnvelope, usize) -> Result<Vec<u8>, WireError> =
        encode_buffered_json_value::<WireTerminalEnvelope>;
    let _: fn(&WireIndexJob, usize) -> Result<Vec<u8>, WireError> =
        encode_buffered_json_value::<WireIndexJob>;
    let _: fn(&WireIndexList, usize) -> Result<Vec<u8>, WireError> =
        encode_buffered_json_value::<WireIndexList>;
    let _: fn(&WireSchemaResponse, usize) -> Result<Vec<u8>, WireError> =
        encode_buffered_json_value::<WireSchemaResponse>;
    let _: fn(&WireNdjsonRecord, usize) -> Result<String, WireError> =
        encode_ndjson_record_capped::<WireNdjsonRecord>;
    let _: fn(&WireResponse, usize) -> Result<String, WireError> =
        encode_ndjson_record_capped::<WireResponse>;
    let _: fn(&WireNdjsonRecord) -> Result<String, WireError> =
        encode_ndjson_record::<WireNdjsonRecord>;
    let _: fn(&WireCell, usize) -> Result<(), WireError> = WireCell::validate_response_size;
    let _: fn(&WireResponse, usize) -> Result<(), WireError> =
        WireResponse::validate_response_sizes;
    let _: StartWithCellCap = BufferedRowsWriter::start_with_cell_cap;
    let _: fn(&mut BufferedRowsWriter, &[ResultCell], &OwnedEntityNames) -> Result<(), WireError> =
        BufferedRowsWriter::write_result_row::<OwnedEntityNames>;
    let _: fn(BufferedRowsWriter) -> Result<Vec<u8>, WireError> = BufferedRowsWriter::finish;
    let _: fn(&WireError) -> ErrorCode = WireError::code;
    let _: usize = MIN_RESPONSE_BYTES;

    // Capabilities and health (`capabilities.rs:128-217`; `src/phase5_gate.rs:189`; `http.rs:746`).
    let _: fn(&str) -> Result<WireCapabilityId, WireError> = WireCapabilityId::parse;
    let _: fn(&WireCapabilityId) -> &str = WireCapabilityId::as_str;
    let _: fn(BTreeMap<String, String>) -> Result<WireCapabilityMetadata, WireError> =
        WireCapabilityMetadata::new;
    let _: fn(&WireCapabilityMetadata) -> &BTreeMap<String, String> =
        WireCapabilityMetadata::reserved;
    let _: fn(Vec<WireCapabilityEntry>) -> Result<WireCapabilityAdvertisement, WireError> =
        WireCapabilityAdvertisement::new;
    let _: fn(&WireCapabilityAdvertisement) -> &[WireCapabilityEntry] =
        WireCapabilityAdvertisement::entries;
    let _: fn(&[u8]) -> Result<WireHealthResponse, WireError> = decode_health_response;
    let _: fn(&WireHealthResponse, usize) -> Result<Vec<u8>, WireError> =
        encode_buffered_json_value::<WireHealthResponse>;
}
