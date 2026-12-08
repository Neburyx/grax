//! Criterion 1 (story W2-8): every consumer call shape and member use of the W2 query surface
//! (inventory §1c), excluding the W3 encoders and `validate_response_sizes` (§1e).
//!
//! Each block cites the consumer line it mirrors (grax-server unless marked grax-cli). A missing
//! member, field, variant, derive or signature is a compile error here, before the consumers
//! themselves can build. Behaviour is proven by the p1–p5 binaries; the assertions here only keep
//! each shape exercised.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::time::Instant;

use grax_core::{
    ErrorCode, IndexJobState, LabelId, PropKeyId, PublicPlanDocument, PublicPlanNode, RelTypeId,
    StatementFailure, StatementOutcome,
};
use grax_wire::{
    convert_failure, convert_outcome, decode_cancel_request, decode_error_response, decode_request,
    decode_response, decode_terminal_envelope, from_json, to_json, EntityNameResolver,
    WireCancelRequest, WireCancelResponse, WireCell, WireControlMetadata, WireEffectiveDeadline,
    WireError, WireErrorCode, WireErrorResponse, WireExecutionMode, WireFramingPreference,
    WireIndexJobState, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WirePlanDocument,
    WireQueryHandle, WireRequest, WireRequestedDeadline, WireResponse, WireResponseBody, WireStats,
    WireTerminalBody, WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion,
    MAX_CAPABILITY_METADATA_ENTRIES, MAX_CAPABILITY_METADATA_KEY_BYTES,
    MAX_CAPABILITY_METADATA_VALUE_BYTES, WIRE_VERSION,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

const HANDLE_BYTES: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
const HANDLE: &str = "AAECAwQFBgcICQoLDA0ODw";

// ---- query handle (inventory §1c) ----------------------------------------------------------

/// `query_registry.rs:21-44`: the registry's newtype derives through the wire handle.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct QueryHandle(WireQueryHandle);

impl QueryHandle {
    fn from_wire(handle: WireQueryHandle) -> Self {
        Self(handle)
    }

    fn as_wire(&self) -> &WireQueryHandle {
        &self.0
    }

    fn as_str(&self) -> &str {
        self.0.as_str()
    }

    fn into_wire(self) -> WireQueryHandle {
        self.0
    }
}

/// `query_registry.rs:461-479`: the handle keys a `HashMap` and is a `BTreeMap` value.
struct RegistryState {
    entries: HashMap<WireQueryHandle, u64>,
    capacity_order: BTreeMap<u64, WireQueryHandle>,
    ttl_order: BTreeMap<(Instant, u64), WireQueryHandle>,
}

#[test]
fn query_handle_shapes() {
    // src/phase5_gate.rs:493-501; grpc.rs:2088: built from 16 entropy bytes.
    let handle = WireQueryHandle::from_bytes(HANDLE_BYTES);
    // tests/phase5_gate.rs:1046: the 22-character text form.
    let text: String = handle.as_str().to_owned();
    assert_eq!(text, HANDLE);

    // http.rs:964,1043,1988: cloned, so the type must not be `Copy` (clippy `clone_on_copy`).
    let kept = handle.clone();
    let registered = QueryHandle::from_wire(handle);
    assert_eq!(registered.as_wire(), &kept);
    assert_eq!(registered.as_str(), HANDLE);
    let mut by_newtype = HashMap::new();
    by_newtype.insert(registered.clone(), ());
    assert!(by_newtype.contains_key(&registered));
    assert_eq!(registered.into_wire(), kept);

    let now = Instant::now();
    let mut state = RegistryState {
        entries: HashMap::new(),
        capacity_order: BTreeMap::new(),
        ttl_order: BTreeMap::new(),
    };
    state.entries.insert(kept.clone(), 1);
    state.capacity_order.insert(1, kept.clone());
    state.ttl_order.insert((now, 1), kept.clone());
    assert_eq!(state.entries.get(&kept), Some(&1));
    assert_eq!(state.capacity_order.get(&1), Some(&kept));
    assert_eq!(state.ttl_order.get(&(now, 1)), Some(&kept));

    // http.rs:2770-2773: a bare JSON string on the wire.
    assert_eq!(to_json(&kept).unwrap(), format!("\"{HANDLE}\""));
    assert_eq!(
        from_json::<WireQueryHandle>(&format!("\"{HANDLE}\"")).unwrap(),
        kept
    );
}

// ---- request (inventory §1c) ---------------------------------------------------------------

/// `phase5_fixture_corpus.rs:132-147`: a full-field literal with the version by value.
fn http_request(
    statement: &str,
    mode: WireExecutionMode,
    framing: WireFramingPreference,
    format_version: WireVersion,
) -> WireRequest {
    WireRequest {
        query_handle: WireQueryHandle::from_bytes(HANDLE_BYTES),
        requested_deadline: None,
        statement: statement.to_owned(),
        params: BTreeMap::new(),
        mode,
        framing,
        format_version,
    }
}

/// `http.rs:956-960`: the server-native mode, mapped by a wildcard-free match.
#[derive(Clone, Copy, Debug, PartialEq)]
enum QueryMode {
    Auto,
    Read,
    Write,
}

fn query_mode(mode: WireExecutionMode) -> QueryMode {
    match mode {
        WireExecutionMode::Auto => QueryMode::Auto,
        WireExecutionMode::Read => QueryMode::Read,
        WireExecutionMode::Write => QueryMode::Write,
    }
}

/// `http.rs:947`: the adapter wraps the decode error through a tuple-variant constructor.
#[derive(Debug)]
enum HttpAdapterError {
    Decode(WireError),
}

/// What `http.rs:947-996` carries forward from a decoded request.
#[derive(Debug)]
struct Admitted {
    mode: QueryMode,
    timeout_ms: Option<u64>,
    registered: QueryHandle,
    query_handle: WireQueryHandle,
    statement: String,
    params: usize,
}

/// `http.rs:935-996`: decode, then move fields out of the request one by one.
fn handle_query(
    bytes: &[u8],
    framing_out: &mut Option<WireFramingPreference>,
) -> Result<Admitted, HttpAdapterError> {
    let req = decode_request(bytes).map_err(HttpAdapterError::Decode)?;
    let timeout_ms = req.requested_deadline.map(|deadline| deadline.timeout_ms);
    let mode = query_mode(req.mode);
    let params = req.params.len();
    let framing = req.framing;
    let query_handle = req.query_handle.clone();
    *framing_out = Some(framing);
    let registered = QueryHandle::from_wire(req.query_handle);
    Ok(Admitted {
        mode,
        timeout_ms,
        registered,
        query_handle,
        statement: req.statement,
        params,
    })
}

#[test]
fn request_shapes() {
    let read = http_request(
        "RETURN 1 AS n",
        WireExecutionMode::Read,
        WireFramingPreference::Json,
        WIRE_VERSION,
    );
    // tests/phase5_gate.rs:1053-1057: struct update syntax over a request.
    let ndjson = WireRequest {
        query_handle: WireQueryHandle::from_bytes([7; 16]),
        framing: WireFramingPreference::Ndjson,
        ..read.clone()
    };
    assert_eq!(ndjson.statement, read.statement);

    // grax-cli remote_backend.rs:6095-6110: `serde_json::to_vec`, value-equal to the key set.
    let encoded = serde_json::to_vec(&read).expect("encode request");
    let value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(
        value,
        serde_json::json!({
            "query_handle": read.query_handle.as_str(),
            "requested_deadline": null,
            "statement": "RETURN 1 AS n",
            "params": {},
            "mode": "read",
            "framing": "json",
            "format_version": WireVersion::CURRENT.0,
        })
    );
    // grax-cli tests/remote_full_surface.rs:227: the lax derived decode.
    let decoded = serde_json::from_slice::<WireRequest>(&encoded).expect("decode request");
    assert_eq!(decoded, read);

    // http.rs:935-996.
    let deadline = WireRequest {
        requested_deadline: Some(WireRequestedDeadline { timeout_ms: 25 }),
        ..read.clone()
    };
    let bytes = to_json(&deadline).unwrap().into_bytes();
    let mut framing_out = None;
    let admitted = handle_query(&bytes, &mut framing_out).expect("a well-formed request");
    assert_eq!(admitted.mode, QueryMode::Read);
    assert_eq!(admitted.timeout_ms, Some(25));
    assert_eq!(admitted.registered.as_wire(), &admitted.query_handle);
    assert_eq!(admitted.statement, "RETURN 1 AS n");
    assert_eq!(admitted.params, 0);
    assert_eq!(framing_out, Some(WireFramingPreference::Json));
    let HttpAdapterError::Decode(error) =
        handle_query(b"{not valid json", &mut framing_out).unwrap_err();
    assert!(matches!(error, WireError::Codec(_)));

    // phase5_fixture_corpus.rs:303-309: an unsupported version is held and encoded as is.
    let stale = http_request(
        "RETURN 1 AS n",
        WireExecutionMode::Read,
        WireFramingPreference::Json,
        WireVersion(1),
    );
    assert!(to_json(&stale).unwrap().ends_with(r#""format_version":1}"#));
    assert_eq!(
        decode_request(to_json(&stale).unwrap().as_bytes()).unwrap_err(),
        WireError::UnsupportedVersion
    );
}

#[test]
fn mode_and_framing_shapes() {
    // http.rs:956-960; grpc.rs:376-378: every mode.
    for (mode, expected) in [
        (WireExecutionMode::Auto, QueryMode::Auto),
        (WireExecutionMode::Read, QueryMode::Read),
        (WireExecutionMode::Write, QueryMode::Write),
    ] {
        // http.rs:956; grax-cli remote_backend.rs:1340-1345: `Copy`, used again after a match.
        assert_eq!(query_mode(mode), expected);
        assert_eq!(
            from_json::<WireExecutionMode>(&to_json(&mode).unwrap()).unwrap(),
            mode
        );
    }

    // http.rs:872,1036,1105: an `Option` out-parameter, then a two-arm match on a `Copy` value.
    let mut framing: Option<WireFramingPreference> = None;
    for preference in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        framing = Some(preference);
        let streamed = match preference {
            WireFramingPreference::Json => false,
            WireFramingPreference::Ndjson => true,
        };
        assert_eq!(streamed, preference == WireFramingPreference::Ndjson);
    }
    assert_eq!(framing, Some(WireFramingPreference::Ndjson));
}

// ---- cancel and control (inventory §1c) ----------------------------------------------------

/// `http.rs:659-672`: decode, move the handle out, acknowledge with a literal.
fn handle_cancel(bytes: &[u8]) -> Result<(QueryHandle, String), HttpAdapterError> {
    let request = decode_cancel_request(bytes).map_err(HttpAdapterError::Decode)?;
    let handle = QueryHandle::from_wire(request.handle);
    let body = to_json(&WireCancelResponse {
        format_version: WIRE_VERSION,
    })
    .expect("encode ack");
    Ok((handle, body))
}

#[test]
fn cancel_and_control_shapes() {
    let handle = WireQueryHandle::from_bytes(HANDLE_BYTES);
    // http.rs:2513-2517: a default control.
    let cancel = WireCancelRequest {
        format_version: WIRE_VERSION,
        handle: handle.clone(),
        control: WireControlMetadata::default(),
    };
    // grax-cli/src/application.rs:1296 (a CLI session's `.control`; the member scan's form).
    assert_eq!(cancel.control, WireControlMetadata::default());
    let cancel_body = to_json(&cancel).expect("encode cancel");
    let (registered, ack) = handle_cancel(cancel_body.as_bytes()).expect("a valid cancel");
    assert_eq!(registered.as_wire(), &handle);
    // http.rs:2584: the acknowledgement bytes.
    assert_eq!(ack, r#"{"format_version":2}"#);

    // http.rs:2723-2730,3394-3400: bounded metadata built with `new(..).expect(..)`.
    let sentinel = WireCancelRequest {
        format_version: WIRE_VERSION,
        handle: handle.clone(),
        control: WireControlMetadata::new(BTreeMap::from([(
            "sentinel".to_owned(),
            "S3A_B_WRONG_OWNER_CONTROL_SENTINEL".to_owned(),
        )]))
        .expect("bounded control metadata"),
    };
    assert_ne!(sentinel, cancel);
    assert_eq!(
        decode_cancel_request(to_json(&sentinel).unwrap().as_bytes()).unwrap(),
        sentinel
    );
    assert_eq!(
        from_json::<WireCancelRequest>(&to_json(&sentinel).unwrap()).unwrap(),
        sentinel
    );

    // Criterion 1: `new` returns `Err` over each `MAX_CAPABILITY_METADATA_*` bound.
    let entries = |count: usize| {
        (0..count)
            .map(|i| (format!("k{i}"), String::new()))
            .collect::<BTreeMap<_, _>>()
    };
    assert!(WireControlMetadata::new(entries(MAX_CAPABILITY_METADATA_ENTRIES)).is_ok());
    let key_at = "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES);
    assert!(WireControlMetadata::new(BTreeMap::from([(key_at, String::new())])).is_ok());
    let value_at = "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES);
    assert!(WireControlMetadata::new(BTreeMap::from([("k".to_owned(), value_at)])).is_ok());
    let over_bounds = [
        entries(MAX_CAPABILITY_METADATA_ENTRIES + 1),
        BTreeMap::from([(
            "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES + 1),
            String::new(),
        )]),
        BTreeMap::from([(
            "k".to_owned(),
            "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1),
        )]),
    ];
    for over in over_bounds {
        let error: WireError = WireControlMetadata::new(over).unwrap_err();
        assert_eq!(error, WireError::InvalidMetadata);
        assert_eq!(error.code(), ErrorCode::InvalidArgument);
    }

    // http.rs:2519-2526,2550-2567: equality, `Copy` and the lax `from_json` decode.
    let expected = WireCancelResponse {
        format_version: WIRE_VERSION,
    };
    let first: WireCancelResponse = from_json(&ack).expect("decode HTTP CancelResponse");
    let repeat = first;
    assert_eq!(first, expected);
    assert_eq!(repeat, first);
}

// ---- error response (inventory §1c) --------------------------------------------------------

/// grax-cli `remote_backend.rs:1811-1813`: a version-first decode, the error made a `String`.
fn decode_error_text(body: &[u8]) -> Result<WireErrorResponse, String> {
    decode_error_response(body).map_err(|error| error.to_string())
}

/// `http.rs:1540-1557`: an over-deep partial plan is dropped so the real code survives.
fn error_body(failure: &StatementFailure) -> String {
    let mut wire_failure = convert_failure(failure);
    if wire_failure
        .partial_plan
        .as_ref()
        .is_some_and(|plan| to_json(plan).is_err())
    {
        wire_failure.partial_plan = None;
    }
    to_json(&wire_failure).unwrap_or_else(|_| String::from("fallback"))
}

fn plan_chain(depth: usize) -> PublicPlanDocument {
    let mut node = PublicPlanNode {
        id: 0,
        name: "Leaf".to_owned(),
        args: vec![],
        children: vec![],
        profile: None,
    };
    for id in 1..depth as u64 {
        node = PublicPlanNode {
            id,
            name: "Nested".to_owned(),
            args: vec![],
            children: vec![node],
            profile: None,
        };
    }
    PublicPlanDocument {
        segments: vec![node],
    }
}

#[test]
fn error_response_shapes() {
    let message = ErrorCode::from(WireErrorCode::InvalidQuery)
        .public_message()
        .to_string();
    // grax-cli remote_backend.rs:4044-4076: full literals, including a future version.
    let well_formed = WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code: WireErrorCode::InvalidQuery,
        message: message.clone(),
        partial_plan: None,
    };
    let future = WireErrorResponse {
        format_version: WireVersion(u32::MAX),
        ..well_formed.clone()
    };
    // grax-cli remote_backend.rs:4152,4231: plain `serde::Serialize`.
    let encoded: Vec<u8> = serde_json::to_vec(&well_formed).unwrap();
    assert_eq!(decode_error_text(&encoded), Ok(well_formed.clone()));
    let future_encoded = serde_json::to_vec(&future).unwrap();
    assert!(decode_error_text(&future_encoded).is_err());
    // phase5_fixture_corpus.rs:313-318: a `&Vec<u8>` argument.
    let fixture_bytes: Vec<u8> = encoded.clone();
    assert_eq!(decode_error_response(&fixture_bytes).unwrap(), well_formed);
    // src/phase5_gate.rs:249,329: the lax `from_json` decode.
    let http_error: WireErrorResponse = from_json(std::str::from_utf8(&encoded).unwrap()).unwrap();
    assert_eq!(http_error.code, WireErrorCode::InvalidQuery);
    assert_eq!(http_error.message, message);

    // http.rs:1882-1925: an over-deep partial plan is dropped, the code kept.
    let over_deep = StatementFailure::with_partial_plan(
        ErrorCode::ResourceLimit,
        plan_chain(grax_wire::MAX_NESTING_DEPTH + 2),
    );
    let body = error_body(&over_deep);
    let decoded = decode_error_text(body.as_bytes()).expect("the real code survives");
    assert_eq!(decoded.code, WireErrorCode::ResourceLimit);
    assert_eq!(decoded.message, ErrorCode::ResourceLimit.public_message());
    assert_eq!(decoded.partial_plan, None);
    let shallow = StatementFailure::with_partial_plan(ErrorCode::ResourceLimit, plan_chain(2));
    let kept: Option<WirePlanDocument> = decode_error_text(error_body(&shallow).as_bytes())
        .unwrap()
        .partial_plan;
    assert!(kept.is_some());
}

// ---- terminal envelope (inventory §1c) -----------------------------------------------------

/// `query_registry.rs:262-267`: a `Copy` enum carrying the reason.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QueryTerminalOutcome {
    Clean,
    Error(ErrorCode),
    Reason(WireTerminalReason),
}

/// `config.rs:378-388`: the server's snapshot of the admitted deadline.
#[derive(Clone, Copy, Debug)]
struct NormalizedQueryDeadline {
    effective_ms: u64,
    clamped: bool,
}

/// `http.rs:146-156`: a wildcard-free reason match.
fn reason_error_code(reason: WireTerminalReason) -> ErrorCode {
    match reason {
        WireTerminalReason::Deadline => ErrorCode::DeadlineExceeded,
        WireTerminalReason::Cancelled | WireTerminalReason::AdministrativeTermination => {
            ErrorCode::Cancelled
        }
        WireTerminalReason::Disconnect | WireTerminalReason::CommitCritical => {
            ErrorCode::InternalError
        }
    }
}

/// `http.rs:205-213`.
fn wire_effective_deadline(
    effective_deadline: Option<NormalizedQueryDeadline>,
) -> Option<WireEffectiveDeadline> {
    effective_deadline.map(|deadline| WireEffectiveDeadline {
        timeout_ms: deadline.effective_ms,
        clamped: deadline.clamped,
    })
}

/// `http.rs:164-201`: the winner projected into a terminal envelope.
fn admitted_terminal_envelope(
    query_handle: WireQueryHandle,
    winner: QueryTerminalOutcome,
    effective_deadline: Option<NormalizedQueryDeadline>,
    rows_returned: u64,
) -> (ErrorCode, WireTerminalEnvelope) {
    let (code, body) = match winner {
        QueryTerminalOutcome::Reason(reason) => (
            reason_error_code(reason),
            WireTerminalBody::Reason {
                reason,
                stats: WireTerminalStats { rows_returned },
            },
        ),
        QueryTerminalOutcome::Error(code) => (
            code,
            WireTerminalBody::Error {
                code: WireErrorCode::from(code),
                message: code.public_message().to_owned(),
            },
        ),
        QueryTerminalOutcome::Clean => (
            ErrorCode::InternalError,
            WireTerminalBody::Error {
                code: WireErrorCode::from(ErrorCode::InternalError),
                message: ErrorCode::InternalError.public_message().to_owned(),
            },
        ),
    };
    let envelope = WireTerminalEnvelope {
        format_version: WIRE_VERSION,
        handle: Some(query_handle),
        effective_deadline: wire_effective_deadline(effective_deadline),
        body,
    };
    (code, envelope)
}

/// grax-cli `remote_backend.rs:1660-1690`: the reason's derived `Debug` names it, and the
/// outcome depends on the request's `Copy` mode (`:1666`).
fn definitive_terminal_reason(
    mode: WireExecutionMode,
    reason: WireTerminalReason,
    url: &str,
) -> (&'static str, String) {
    let message = format!("request to {url} ended with terminal reason {reason:?}");
    let outcome = match reason {
        WireTerminalReason::Deadline
        | WireTerminalReason::Cancelled
        | WireTerminalReason::AdministrativeTermination => {
            if mode == WireExecutionMode::Write {
                "not applied"
            } else {
                "remote"
            }
        }
        WireTerminalReason::CommitCritical => {
            if mode == WireExecutionMode::Write {
                "committed"
            } else {
                "invalid"
            }
        }
        WireTerminalReason::Disconnect => "invalid",
    };
    (outcome, message)
}

/// src/phase5_gate.rs:596, :3300, :4392, :4650 match single body arms; this mirror is exhaustive.
fn terminal_rows(body: &WireTerminalBody) -> Option<u64> {
    match body {
        WireTerminalBody::Clean { stats } => Some(stats.rows_returned),
        WireTerminalBody::Error { code, message } => {
            assert_eq!(message, ErrorCode::from(*code).public_message());
            None
        }
        WireTerminalBody::Reason { reason, stats } => {
            assert_ne!(reason_error_code(*reason), ErrorCode::InternalError);
            Some(stats.rows_returned)
        }
    }
}

#[test]
fn terminal_shapes() {
    let deadline = Some(NormalizedQueryDeadline {
        effective_ms: 30_000,
        clamped: false,
    });
    // src/phase5_gate.rs:4423-4440: a reason array iterated by value (`Copy`).
    let cases: [(&str, WireTerminalReason); 2] = [
        ("cancel", WireTerminalReason::Cancelled),
        ("admin", WireTerminalReason::AdministrativeTermination),
    ];
    for (label, reason) in cases {
        let winner = QueryTerminalOutcome::Reason(reason);
        let (code, envelope) = admitted_terminal_envelope(
            WireQueryHandle::from_bytes(HANDLE_BYTES),
            winner,
            deadline,
            1,
        );
        assert_eq!(code, ErrorCode::Cancelled, "{label}");
        assert_eq!(terminal_rows(&envelope.body), Some(1));
        assert_eq!(
            envelope.effective_deadline,
            Some(WireEffectiveDeadline {
                timeout_ms: 30_000,
                clamped: false,
            })
        );
        // grax-cli remote_backend.rs:1817-1823: the strict decode over `&[u8]`.
        let encoded = serde_json::to_vec(&envelope).unwrap();
        assert_eq!(decode_terminal_envelope(&encoded).unwrap(), envelope);
        // src/phase5_gate.rs:590: the lax `from_json` decode.
        let decoded: WireTerminalEnvelope =
            from_json(std::str::from_utf8(&encoded).unwrap()).unwrap();
        assert_eq!(decoded, envelope);
    }

    for winner in [
        QueryTerminalOutcome::Clean,
        QueryTerminalOutcome::Error(ErrorCode::SyntaxError),
    ] {
        let (_, envelope) =
            admitted_terminal_envelope(WireQueryHandle::from_bytes(HANDLE_BYTES), winner, None, 0);
        assert_eq!(terminal_rows(&envelope.body), None);
        assert_eq!(envelope.effective_deadline, None);
    }

    // grax-cli remote_backend.rs:4423.
    let mode = WireExecutionMode::Write;
    let (outcome, message) = definitive_terminal_reason(
        mode,
        WireTerminalReason::AdministrativeTermination,
        "http://127.0.0.1:1",
    );
    assert_eq!(outcome, "not applied");
    assert!(message.contains("AdministrativeTermination"));
    let committed = definitive_terminal_reason(mode, WireTerminalReason::CommitCritical, "u").0;
    assert_eq!(committed, "committed");
    let read = WireExecutionMode::Read;
    assert_eq!(
        definitive_terminal_reason(read, WireTerminalReason::Deadline, "u").0,
        "remote"
    );
    assert_eq!(
        definitive_terminal_reason(read, WireTerminalReason::Disconnect, "u").0,
        "invalid"
    );
    assert_eq!(
        reason_error_code(WireTerminalReason::Deadline),
        ErrorCode::DeadlineExceeded
    );
    assert_eq!(
        reason_error_code(WireTerminalReason::CommitCritical),
        ErrorCode::InternalError
    );
}

// ---- NDJSON records (inventory §1c) --------------------------------------------------------

/// grax-cli `presentation.rs:398-424`: a header, the rows, and a clean terminal.
fn render_ndjson(columns: &[String], rows: &[Vec<WireCell>]) -> String {
    let mut out = String::new();
    let header = WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: columns.to_vec(),
    });
    out.push_str(&to_json(&header).unwrap());
    out.push('\n');
    for values in rows {
        let record = WireNdjsonRecord::Row(WireNdjsonRow {
            values: values.clone(),
        });
        out.push_str(&to_json(&record).unwrap());
        out.push('\n');
    }
    let rows_returned = rows.len() as u64;
    let terminal = WireNdjsonRecord::Terminal(WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: None,
        effective_deadline: None,
        body: WireTerminalBody::Clean {
            stats: WireTerminalStats { rows_returned },
        },
    });
    out.push_str(&to_json(&terminal).unwrap());
    out.push('\n');
    out
}

#[test]
fn ndjson_shapes() {
    let columns = vec!["n".to_owned()];
    let rows = vec![vec![WireCell::Int(1)], vec![WireCell::Null]];
    let text = render_ndjson(&columns, &rows);

    // phase5_fixture_corpus.rs:210-213; grax-cli embedded_backend.rs:1199-1203.
    let records: Vec<WireNdjsonRecord> = text
        .lines()
        .map(|line| from_json(line).expect("decode a real NDJSON record"))
        .collect();
    assert_eq!(records.len(), 4);

    // grax-cli embedded_backend.rs:1208-1240: every arm, wildcard-free.
    let mut seen_rows = Vec::new();
    for record in &records {
        match record {
            WireNdjsonRecord::Header(header) => assert_eq!(header.columns, columns),
            WireNdjsonRecord::Row(row) => seen_rows.push(row.values.clone()),
            WireNdjsonRecord::Terminal(envelope) => match &envelope.body {
                WireTerminalBody::Clean { stats } => assert_eq!(stats.rows_returned, 2),
                other => panic!("expected a clean terminal, got {other:?}"),
            },
        }
    }
    assert_eq!(seen_rows, rows);

    // phase5_fixture_corpus.rs:216-232: by-value moves out of decoded records.
    let expected_columns = match from_json::<WireNdjsonRecord>(text.lines().next().unwrap()) {
        Ok(WireNdjsonRecord::Header(header)) => header.columns,
        other => panic!("a header record: {other:?}"),
    };
    assert_eq!(expected_columns, columns);

    // grax-cli remote_backend.rs:6535: a by-value match on an owned envelope's body.
    let terminal: WireNdjsonRecord = from_json(text.lines().last().unwrap()).unwrap();
    match terminal {
        WireNdjsonRecord::Terminal(envelope) => match envelope.body {
            WireTerminalBody::Clean { stats } => assert_eq!(stats.rows_returned, 2),
            other => panic!("expected a Clean terminal body, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Terminal, got {other:?}"),
    }
}

// ---- success response (inventory §1c) ------------------------------------------------------

/// `tests/support/client.rs:23-27`: the client's outcome holds a whole response.
#[derive(Clone, Debug, PartialEq)]
enum ClientWriteOutcome {
    Committed(WireResponse),
    Failed(ErrorCode),
    OutcomeUnknown,
}

/// grax-cli `presentation.rs:434-439`: wire-owned DDL state read through a reference.
struct DdlPresentation {
    job_id: u32,
    index_id: u32,
    generation: u32,
    state: WireIndexJobState,
}

/// grax-cli `administration.rs:145-152`: a wildcard-free state rendering.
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

/// grax-cli `presentation.rs:445-470`: `state` is copied out of a borrowed presentation twice.
fn render_ddl(presentation: &DdlPresentation) -> (String, String) {
    let table = format!(
        "Job {}: state={}",
        presentation.job_id,
        render_index_job_state(presentation.state)
    );
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Ddl {
            job_id: presentation.job_id,
            index_id: presentation.index_id,
            generation: presentation.generation,
            state: presentation.state,
        },
    };
    (table, to_json(&response).unwrap())
}

/// grax-cli `remote_backend.rs:6015-6050` constructs all five bodies; exhaustive by construction
/// here.
fn body_kind(body: &WireResponseBody) -> &'static str {
    match body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => {
            assert_eq!(stats.rows_returned, rows.len() as u64);
            assert!(!columns.is_empty());
            "rows"
        }
        WireResponseBody::Write {
            columns: _,
            rows: _,
            stats: WireStats { rows_returned: _ },
        } => "write",
        WireResponseBody::Ddl {
            job_id: _,
            index_id: _,
            generation: _,
            state,
        } => render_index_job_state(*state),
        WireResponseBody::Plan { plan } => {
            assert!(plan.validate().is_ok());
            "plan"
        }
        WireResponseBody::Committed => "committed",
    }
}

#[test]
fn response_shapes() {
    let rows_body = WireResponseBody::Rows {
        columns: vec!["n".to_string()],
        rows: vec![vec![WireCell::Int(1)]],
        stats: WireStats { rows_returned: 1 },
    };
    let bodies = [
        rows_body.clone(),
        WireResponseBody::Write {
            columns: vec!["n".to_string()],
            rows: vec![],
            stats: WireStats { rows_returned: 0 },
        },
        WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: WireIndexJobState::Building,
        },
        WireResponseBody::Plan {
            plan: WirePlanDocument::from(plan_chain(2)),
        },
        WireResponseBody::Committed,
    ];
    let kinds: Vec<&str> = bodies.iter().map(body_kind).collect();
    assert_eq!(kinds, ["rows", "write", "BUILDING", "plan", "committed"]);

    for body in bodies {
        // grax-cli remote_backend.rs:4030-4043: a full-field literal.
        let response = WireResponse {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body,
        };
        // grax-cli remote_backend.rs:6125: plain `serde::Serialize`.
        let encoded = serde_json::to_vec(&response).expect("encode response");
        // grax-cli remote_backend.rs:1834: the strict decode over `&[u8]`.
        assert_eq!(decode_response(&encoded).unwrap(), response);
        // grax-cli tests/machine_rendering.rs:70: the lax `from_json` decode.
        let decoded: WireResponse = from_json(std::str::from_utf8(&encoded).unwrap()).unwrap();
        assert_eq!(decoded, response);
    }

    // http.rs:1042-1060: the handle and deadline are assigned, the deadline reused (`Copy`).
    let effective_deadline = Some(WireEffectiveDeadline {
        timeout_ms: 30_000,
        clamped: false,
    });
    let query_handle = WireQueryHandle::from_bytes(HANDLE_BYTES);
    let mut wire = WireResponse {
        format_version: WireVersion::CURRENT,
        handle: None,
        effective_deadline: None,
        body: rows_body,
    };
    wire.handle = Some(query_handle.clone());
    wire.effective_deadline = effective_deadline;
    let committed = WireResponse {
        handle: Some(query_handle.clone()),
        effective_deadline,
        format_version: WIRE_VERSION,
        body: WireResponseBody::Committed,
    };
    assert_eq!(wire.effective_deadline, committed.effective_deadline);

    // tests/support/client.rs:23-27.
    let outcome = ClientWriteOutcome::Committed(committed.clone());
    assert_eq!(outcome.clone(), ClientWriteOutcome::Committed(committed));
    assert_ne!(outcome, ClientWriteOutcome::Failed(ErrorCode::Cancelled));
    assert_ne!(outcome, ClientWriteOutcome::OutcomeUnknown);

    // grax-cli presentation.rs:434-470.
    let presentation = DdlPresentation {
        job_id: 4,
        index_id: 5,
        generation: 6,
        state: WireIndexJobState::Online,
    };
    let (table, json) = render_ddl(&presentation);
    assert_eq!(table, "Job 4: state=ONLINE");
    assert!(json.contains(r#""state":"online""#));

    // grax-cli statement_worker.rs:3293-3302: a by-value match with a `Debug` fallback.
    let decoded: WireResponse = from_json(&json).unwrap();
    match decoded.body {
        WireResponseBody::Ddl { state, .. } => assert_eq!(state, WireIndexJobState::Online),
        other => panic!("expected WireResponseBody::Ddl, got {other:?}"),
    }

    // grax-cli remote_backend.rs:6352-6357: the members encoded separately.
    let stats_json = serde_json::to_string(&WireStats { rows_returned: 1 }).unwrap();
    assert_eq!(stats_json, r#"{"rows_returned":1}"#);
}

// ---- conversions (inventory §1c) -----------------------------------------------------------

struct Names;

impl EntityNameResolver for Names {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Ok("Person")
    }

    fn reltype(&self, _: RelTypeId) -> Result<&str, WireError> {
        Ok("KNOWS")
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Ok("name")
    }
}

fn empty_rows() -> StatementOutcome {
    StatementOutcome::Rows {
        columns: vec!["n".to_owned()],
        rows: vec![],
    }
}

/// `http.rs:1038-1046`: the conversion unified with a resolver-load failure, then completed.
fn convert_json(
    outcome: StatementOutcome,
    names: Result<Names, String>,
    query_handle: &WireQueryHandle,
    effective_deadline: Option<WireEffectiveDeadline>,
) -> Result<WireResponse, WireError> {
    match names {
        Ok(names) => convert_outcome(outcome, &names),
        Err(error) => Err(WireError::Codec(error)),
    }
    .map(|mut wire| {
        wire.handle = Some(query_handle.clone());
        wire.effective_deadline = effective_deadline;
        wire
    })
}

#[test]
fn conversion_shapes() {
    let query_handle = WireQueryHandle::from_bytes(HANDLE_BYTES);
    let wire = convert_json(
        StatementOutcome::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: IndexJobState::Online,
        },
        Ok(Names),
        &query_handle,
        None,
    )
    .expect("a DDL outcome converts");
    assert_eq!(wire.handle.as_ref(), Some(&query_handle));
    assert_eq!(body_kind(&wire.body), "ONLINE");
    assert!(matches!(
        convert_json(empty_rows(), Err("names".to_owned()), &query_handle, None),
        Err(WireError::Codec(_))
    ));

    // admin.rs:153: a resolver behind a reference to an unsized type.
    let dynamic: &dyn EntityNameResolver = &Names;
    assert!(convert_outcome(empty_rows(), dynamic).is_ok());

    // grax-cli administration.rs:78; admin.rs:227: by value, every state.
    for (state, rendered) in [
        (IndexJobState::Building, "BUILDING"),
        (IndexJobState::Online, "ONLINE"),
        (IndexJobState::Failed, "FAILED"),
        (IndexJobState::Cancelled, "CANCELLED"),
        (IndexJobState::Dropping, "DROPPING"),
        (IndexJobState::Removed, "REMOVED"),
    ] {
        assert_eq!(
            render_index_job_state(WireIndexJobState::from(state)),
            rendered
        );
    }

    // http.rs:1545: infallible, borrowing the failure.
    let failure = StatementFailure::new(ErrorCode::SyntaxError);
    let wire_failure: WireErrorResponse = convert_failure(&failure);
    assert_eq!(wire_failure.message, failure.public_message());
}

// ---- trait bounds and signatures (inventory §1c) -------------------------------------------

fn serde_both<T: Serialize + DeserializeOwned + Debug + PartialEq>(value: &T) {
    let text = to_json(value).expect("encode");
    assert_eq!(&from_json::<T>(&text).expect("decode"), value);
}

/// `grpc.rs:1246-1249`: the run stream holding these must be `Send + 'static`.
fn send_static<T: Send + 'static>() {}

#[test]
fn trait_bound_shapes() {
    let handle = WireQueryHandle::from_bytes(HANDLE_BYTES);
    let deadline = WireEffectiveDeadline {
        timeout_ms: 1,
        clamped: true,
    };
    let terminal = WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: Some(handle.clone()),
        effective_deadline: Some(deadline),
        body: WireTerminalBody::Reason {
            reason: WireTerminalReason::Deadline,
            stats: WireTerminalStats { rows_returned: 0 },
        },
    };
    let response = WireResponse {
        format_version: WireVersion::CURRENT,
        handle: Some(handle.clone()),
        effective_deadline: Some(deadline),
        body: WireResponseBody::Committed,
    };

    // Every W2 DTO is `Serialize + Deserialize` (inventory §1c; `to_json`/`from_json` sites).
    serde_both(&handle);
    serde_both(&http_request(
        "RETURN 1",
        WireExecutionMode::Auto,
        WireFramingPreference::Ndjson,
        WIRE_VERSION,
    ));
    serde_both(&WireExecutionMode::Write);
    serde_both(&WireFramingPreference::Json);
    serde_both(&WireRequestedDeadline { timeout_ms: 0 });
    serde_both(&WireControlMetadata::default());
    serde_both(&WireCancelRequest {
        format_version: WIRE_VERSION,
        handle: handle.clone(),
        control: WireControlMetadata::default(),
    });
    serde_both(&WireCancelResponse {
        format_version: WIRE_VERSION,
    });
    serde_both(&convert_failure(&StatementFailure::new(
        ErrorCode::Cancelled,
    )));
    serde_both(&terminal);
    serde_both(&terminal.body);
    serde_both(&WireTerminalReason::CommitCritical);
    serde_both(&WireTerminalStats { rows_returned: 3 });
    serde_both(&deadline);
    serde_both(&WireNdjsonRecord::Terminal(terminal.clone()));
    serde_both(&WireNdjsonHeader {
        format_version: WIRE_VERSION,
        columns: vec![],
    });
    serde_both(&WireNdjsonRow { values: vec![] });
    serde_both(&response);
    serde_both(&response.body);
    serde_both(&WireStats { rows_returned: 2 });
    serde_both(&WireIndexJobState::Removed);

    send_static::<WireQueryHandle>();
    send_static::<Option<WireEffectiveDeadline>>();
    send_static::<WireTerminalEnvelope>();
    send_static::<WireResponse>();
    send_static::<WireRequest>();

    // The exact signatures the consumers call (inventory §1c "Decoders" and "Converters").
    // Intentionally stricter than the consumers need: these pins are change detectors.
    let _: fn(&[u8]) -> Result<WireRequest, WireError> = decode_request;
    let _: fn(&[u8]) -> Result<WireCancelRequest, WireError> = decode_cancel_request;
    let _: fn(&[u8]) -> Result<WireErrorResponse, WireError> = decode_error_response;
    let _: fn(&[u8]) -> Result<WireResponse, WireError> = decode_response;
    let _: fn(&[u8]) -> Result<WireTerminalEnvelope, WireError> = decode_terminal_envelope;
    let _: fn(&StatementFailure) -> WireErrorResponse = convert_failure;
    let _: fn(StatementOutcome, &Names) -> Result<WireResponse, WireError> = convert_outcome;
    let _: fn(BTreeMap<String, String>) -> Result<WireControlMetadata, WireError> =
        WireControlMetadata::new;
    let _: fn([u8; 16]) -> WireQueryHandle = WireQueryHandle::from_bytes;
    let _: fn(&WireQueryHandle) -> &str = WireQueryHandle::as_str;
    let _: fn(grax_core::IndexJobState) -> WireIndexJobState = WireIndexJobState::from;
}
