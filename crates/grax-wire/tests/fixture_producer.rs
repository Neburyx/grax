//! The producer invariants over every case `all_cases()` returns: the naming rule, the
//! Request, Value and Cell families' own coverage, the Error family, the Response and
//! NDJSON pinned ids, the Health and Admin families, the Control documents and
//! streams, the unsupported-version cases, the non-canonical and bound cases, and the
//! closing coverage check (every family, twin and pinned id has a producer
//! case).

use std::collections::{BTreeMap, BTreeSet};

use grax_core::{DatabaseId, ErrorCode};
use grax_wire::fixtures::{all_cases, FixtureCase, FixtureEncoding, FixtureFamily};
use grax_wire::proto::{self, row_batch, RowBatch, RunRequest};
use grax_wire::{
    consume_json_failure, consume_json_ndjson_read, consume_json_response, consume_proto_failure,
    consume_proto_run, consume_proto_terminal, decode_cancel_request, decode_error_response,
    decode_health_response, decode_index_ddl_request, decode_index_job, decode_index_list,
    decode_readiness_response, decode_request, decode_response, decode_schema_response,
    decode_terminal_envelope, fold_terminal_envelope, from_json, to_json, ConsumerFailure,
    ConsumerOutcome, ConsumerTerminal, ReadOutcome, TerminalFoldOutcome, WireCancelResponse,
    WireCapabilityAdvertisement, WireCell, WireEffectiveDeadline, WireError, WireErrorCode,
    WireExecutionMode, WireFramingPreference, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow,
    WireQueryHandle, WireRequestedDeadline, WireResponseBody, WireStats, WireTerminalBody,
    WireTerminalReason, WireValue, WireVersion, MAX_NESTING_DEPTH, MAX_VALUE_BYTES, WIRE_VERSION,
};
use grax_wire::{decode_backup_report, decode_backup_request};
use grax_wire::{decode_compaction_report, decode_compaction_request, decode_operation_refusal};
use prost::Message;

// ---- the naming rule ---------------------------------------------------------------------------

/// Copied from `grax-testkit/src/fixtures.rs:27-47`, reversed.
fn family_str(family: FixtureFamily) -> &'static str {
    match family {
        FixtureFamily::Request => "request",
        FixtureFamily::Value => "value",
        FixtureFamily::Cell => "cell",
        FixtureFamily::Control => "control",
        FixtureFamily::Response => "response",
        FixtureFamily::Ndjson => "ndjson",
        FixtureFamily::Error => "error",
        FixtureFamily::Health => "health",
        FixtureFamily::Admin => "admin",
    }
}

/// Reserved for the boundary and version cases, which live in the Control family only.
const CONTROL_PREFIXES: [&str; 3] = ["unsupported_version_", "non_canonical_", "bound_"];

/// The first way `case` breaks the naming rule, if any.
fn naming_violation(case: &FixtureCase) -> Option<String> {
    let id = case.id.as_str();
    let (base, protobuf) = match id.strip_suffix(".protobuf") {
        Some(base) => (base, true),
        None => (id, false),
    };
    if protobuf != (case.encoding == FixtureEncoding::Protobuf) {
        return Some(format!(
            "{id}: the .protobuf suffix disagrees with the encoding"
        ));
    }
    let family = family_str(case.family);
    let Some(name) = base
        .strip_prefix(family)
        .and_then(|rest| rest.strip_prefix('.'))
    else {
        return Some(format!("{id}: not in family {family}"));
    };
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Some(format!("{id}: name {name:?} is not [a-z0-9_]+"));
    }
    let stem = format!("{family}/{name}");
    let path_ok = if protobuf {
        case.path == format!("{stem}.pb")
    } else {
        case.path == format!("{stem}.json") || case.path == format!("{stem}.ndjson")
    };
    if !path_ok {
        return Some(format!("{id}: path {} does not match", case.path));
    }
    if case.family != FixtureFamily::Control
        && CONTROL_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
    {
        return Some(format!("{id}: a Control-only prefix outside Control"));
    }
    None
}

#[test]
fn all_cases_is_deterministic() {
    assert_eq!(all_cases(), all_cases());
}

#[test]
fn ids_are_unique_and_strictly_sorted() {
    let cases = all_cases();
    assert!(!cases.is_empty());
    // grax-testkit/src/fixtures.rs:118-123: `pair[0] < pair[1]`.
    for pair in cases.windows(2) {
        assert!(
            pair[0].id < pair[1].id,
            "{} must sort strictly before {}",
            pair[0].id,
            pair[1].id
        );
    }
}

#[test]
fn every_case_follows_the_naming_rule() {
    let violations: Vec<String> = all_cases().iter().filter_map(naming_violation).collect();
    assert!(violations.is_empty(), "{violations:?}");
}

#[test]
fn single_document_json_files_carry_no_trailing_newline() {
    // Only `.ndjson` streams end with the newline `encode_ndjson_record` emits.
    for case in all_cases().iter().filter(|c| c.path.ends_with(".json")) {
        assert!(
            !case.bytes.ends_with(b"\n"),
            "{} ends with a newline",
            case.id
        );
    }
}

#[test]
fn naming_rule_checker_rejects_each_planted_violation() {
    let case = |family, encoding, id: &str, path: &str| FixtureCase {
        family,
        encoding,
        id: id.to_owned(),
        path: path.to_owned(),
        bytes: Vec::new(),
    };
    use FixtureEncoding::{Json, Protobuf};
    use FixtureFamily::{Control, Request, Value};
    for valid in [
        case(Request, Json, "request.mode_read", "request/mode_read.json"),
        case(
            Request,
            Protobuf,
            "request.mode_read.protobuf",
            "request/mode_read.pb",
        ),
        case(Control, Json, "control.stream_1", "control/stream_1.ndjson"),
        case(
            Control,
            Json,
            "control.bound_x_exact",
            "control/bound_x_exact.json",
        ),
    ] {
        assert_eq!(naming_violation(&valid), None, "{}", valid.id);
    }
    for planted in [
        case(Value, Json, "request.mode_read", "request/mode_read.json"),
        case(Request, Json, "request.Mode_read", "request/Mode_read.json"),
        case(Request, Json, "request.mode-read", "request/mode-read.json"),
        case(Request, Json, "request.", "request/.json"),
        case(
            Request,
            Json,
            "request.mode_read.protobuf",
            "request/mode_read.pb",
        ),
        case(
            Request,
            Protobuf,
            "request.mode_read",
            "request/mode_read.pb",
        ),
        case(Request, Json, "request.mode_read", "request/mode_read.pb"),
        case(
            Request,
            Protobuf,
            "request.mode_read.protobuf",
            "request/mode_read.json",
        ),
        case(Request, Json, "request.mode_read", "value/mode_read.json"),
        case(
            Value,
            Json,
            "value.bound_x_exact",
            "value/bound_x_exact.json",
        ),
        case(
            Request,
            Json,
            "request.non_canonical_x",
            "request/non_canonical_x.json",
        ),
        case(
            Value,
            Json,
            "value.unsupported_version_x",
            "value/unsupported_version_x.json",
        ),
    ] {
        assert!(
            naming_violation(&planted).is_some(),
            "{} accepted",
            planted.id
        );
    }
}

// ---- the Request family ------------------------------------------------------------------------

struct Expected {
    name: &'static str,
    statement: &'static str,
    mode: WireExecutionMode,
    framing: WireFramingPreference,
    params: BTreeMap<String, WireCell>,
    deadline_ms: Option<u64>,
}

fn requests() -> [Expected; 6] {
    use WireExecutionMode::{Auto, Read, Write};
    use WireFramingPreference::{Json, Ndjson};
    let cell_map = |entries: Vec<(&str, WireCell)>| -> BTreeMap<String, WireCell> {
        entries
            .into_iter()
            .map(|(name, cell)| (name.to_owned(), cell))
            .collect()
    };
    let one = "RETURN 1 AS n";
    let expected = |name, statement, mode, framing, params, deadline_ms| Expected {
        name,
        statement,
        mode,
        framing,
        params,
        deadline_ms,
    };
    [
        expected("framing_ndjson", one, Read, Ndjson, BTreeMap::new(), None),
        expected("mode_auto", one, Auto, Json, BTreeMap::new(), None),
        expected("mode_read", one, Read, Json, BTreeMap::new(), None),
        expected(
            "mode_write",
            "CREATE (:Fixture {name: $name})",
            Write,
            Json,
            cell_map(vec![("name", WireCell::Str("fixture".to_owned()))]),
            None,
        ),
        expected(
            "params",
            "RETURN $i AS i",
            Read,
            Json,
            cell_map(vec![
                ("b", WireCell::Bool(true)),
                ("f", WireCell::Float(1.5)),
                ("i", WireCell::Int(42)),
                (
                    "l",
                    WireCell::List(vec![WireCell::Int(1), WireCell::Str("two".to_owned())]),
                ),
                ("m", WireCell::Map(cell_map(vec![("k", WireCell::Int(3))]))),
                ("n", WireCell::Null),
                ("s", WireCell::Str("text".to_owned())),
            ]),
            None,
        ),
        expected(
            "requested_deadline",
            one,
            Read,
            Json,
            BTreeMap::new(),
            Some(5_000),
        ),
    ]
}

fn case(cases: &[FixtureCase], id: &str) -> FixtureCase {
    cases
        .iter()
        .find(|c| c.id == id)
        .cloned()
        .unwrap_or_else(|| panic!("missing case {id}"))
}

#[test]
fn request_cases_decode_to_their_documents() {
    let cases = all_cases();
    let request_ids: BTreeSet<&str> = cases
        .iter()
        .filter(|c| c.family == FixtureFamily::Request)
        .map(|c| c.id.as_str())
        .collect();
    let requests = requests();
    let expected_ids: BTreeSet<String> = requests
        .iter()
        .flat_map(|e| {
            [
                format!("request.{}", e.name),
                format!("request.{}.protobuf", e.name),
            ]
        })
        .collect();
    assert_eq!(
        request_ids,
        expected_ids.iter().map(String::as_str).collect(),
        "every Request case is in the table, and every row has its twin"
    );
    // The producer's fixed handle, restated: every Request case carries it.
    let handle = WireQueryHandle::from_bytes([
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ]);

    for expected in &requests {
        let json = case(&cases, &format!("request.{}", expected.name));
        let request = decode_request(&json.bytes).unwrap_or_else(|e| panic!("{}: {e}", json.id));
        assert_eq!(
            (
                request.statement.as_str(),
                request.mode,
                request.framing,
                &request.params,
                request.requested_deadline,
                request.format_version,
                &request.query_handle,
            ),
            (
                expected.statement,
                expected.mode,
                expected.framing,
                &expected.params,
                expected
                    .deadline_ms
                    .map(|timeout_ms| WireRequestedDeadline { timeout_ms }),
                WIRE_VERSION,
                &handle,
            ),
            "{}",
            json.id
        );

        let twin = case(&cases, &format!("request.{}.protobuf", expected.name));
        let run = RunRequest::decode(twin.bytes.as_slice())
            .unwrap_or_else(|e| panic!("{}: {e}", twin.id));
        let params = proto::run_request_params(&run).unwrap_or_else(|e| panic!("{}: {e}", twin.id));
        let twin_handle = run
            .query_handle
            .as_ref()
            .map(proto::proto_query_handle_to_wire)
            .transpose()
            .unwrap_or_else(|e| panic!("{}: {e}", twin.id));
        assert_eq!(
            (
                run.format_version,
                run.statement.as_str(),
                proto::proto_execution_mode(run.mode),
                &params,
                run.requested_deadline.map(|d| d.timeout_ms),
                twin_handle.as_ref(),
            ),
            (
                WIRE_VERSION.0,
                expected.statement,
                Ok(expected.mode),
                &expected.params,
                expected.deadline_ms,
                Some(&handle),
            ),
            "{}",
            twin.id
        );
    }
}

// ---- the Value and Cell families ---------------------------------------------------------------

fn family_ids(cases: &[FixtureCase], family: FixtureFamily) -> BTreeSet<&str> {
    cases
        .iter()
        .filter(|c| c.family == family)
        .map(|c| c.id.as_str())
        .collect()
}

/// `<prefix>.<name>` for every name, plus its `.protobuf` twin where the name is twinned.
fn expected_ids<'a>(prefix: &str, names: impl Iterator<Item = (&'a str, bool)>) -> Vec<String> {
    names
        .flat_map(|(name, twinned)| {
            let twin = twinned.then(|| format!("{prefix}.{name}.protobuf"));
            [Some(format!("{prefix}.{name}")), twin]
        })
        .flatten()
        .collect()
}

/// A twin's cell, re-encoded: compared with the same literal as its JSON sibling, not with it.
fn twin_json(twin: &FixtureCase) -> String {
    let value = proto::Value::decode(twin.bytes.as_slice()).unwrap_or_else(|e| panic!("{e}"));
    let cell = proto::value_to_wire_cell(&value).unwrap_or_else(|e| panic!("{}: {e}", twin.id));
    to_json(&cell).unwrap_or_else(|e| panic!("{}: {e}", twin.id))
}

#[test]
fn value_cases_decode_and_refusals_are_rejected() {
    // (name, JSON, refused by the native model)
    let table = [
        ("bool", "true", false),
        ("float", "1.5", false),
        ("float_zero", "0.0", false),
        ("int_max_safe", "9007199254740991", false),
        ("int_min_safe", "-9007199254740991", false),
        ("list", r#"[1,"two",null]"#, false),
        ("map", r#"{"a":{"b":[true]},"k":3}"#, false),
        ("null", "null", false),
        ("string", r#""text""#, false),
        ("refuse_bytes", r#"{"$grax":"bytes","v":"AA=="}"#, true),
        ("refuse_inf", r#"{"$grax":"f64","v":"inf"}"#, true),
        ("refuse_neg_zero", r#"{"$grax":"f64","v":"-0"}"#, true),
        (
            "refuse_nested_neg_zero",
            r#"[{"$grax":"f64","v":"-0"}]"#,
            true,
        ),
        (
            "refuse_reserved_key",
            r#"{"$grax":"map","v":{"$grax-user":1}}"#,
            true,
        ),
        (
            "refuse_unsafe_int",
            r#"{"$grax":"int","v":"9007199254740992"}"#,
            true,
        ),
    ];
    let cases = all_cases();
    let expected = expected_ids(
        "value",
        table.iter().map(|(name, _, refused)| (*name, !refused)),
    );
    assert_eq!(
        family_ids(&cases, FixtureFamily::Value),
        expected.iter().map(String::as_str).collect(),
        "every valid Value case has its twin; refusals are JSON only"
    );
    for (name, literal, refused) in table {
        let json = case(&cases, &format!("value.{name}"));
        assert_eq!(json.bytes, literal.as_bytes(), "{}", json.id);
        let cell: WireCell = from_json(literal).unwrap_or_else(|e| panic!("{}: {e}", json.id));
        assert_eq!(to_json(&cell).as_deref(), Ok(literal), "{}", json.id);
        let native = from_json::<WireValue>(literal);
        if refused {
            assert_eq!(native, Err(WireError::UnsupportedValue), "{}", json.id);
        } else {
            let value = native.unwrap_or_else(|e| panic!("{}: {e}", json.id));
            assert_eq!(to_json(&value).as_deref(), Ok(literal), "{}", json.id);
            let twin = case(&cases, &format!("value.{name}.protobuf"));
            assert_eq!(twin_json(&twin), literal, "{}", twin.id);
        }
    }
}

#[test]
fn cell_cases_decode_through_both_encodings() {
    // spec/wire-format.md :144, :150, :156, :164, :172, :176, :184, :188, :199, :207, verbatim;
    // then the minimal path and the database UUID case.
    let table = [
        ("bytes", r#"{"$grax":"bytes","v":"AAEC/w=="}"#),
        (
            "collect_node",
            r#"[{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}},{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"43","labels":["Person"],"props":{"name":"Grace"}}}]"#,
        ),
        (
            "database_uuid",
            r#"{"$grax":"node","v":{"db":"fedcba98765432100123456789abcdef","id":"1","labels":[],"props":{}}}"#,
        ),
        (
            "edge",
            r#"{"$grax":"edge","v":{"db":"00000000000000000000000000001234","id":"5","type":"KNOWS","src":"42","dst":"43","props":{"since":2026}}}"#,
        ),
        ("float_nan", r#"{"$grax":"f64","v":"nan"}"#),
        ("float_neg_zero", r#"{"$grax":"f64","v":"-0"}"#),
        ("int_unsafe", r#"{"$grax":"int","v":"9007199254740992"}"#),
        (
            "map_escape",
            r#"{"$grax":"map","v":{"$grax-user":"literal","plain":1}}"#,
        ),
        (
            "node",
            r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"age":36,"name":"Ada"}}}"#,
        ),
        (
            "path",
            r#"{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42","43"],"edges":["5"]}}"#,
        ),
        (
            "path_single_node",
            r#"{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42"],"edges":[]}}"#,
        ),
        ("str_lookalike", r#""9007199254740992""#),
    ];
    let cases = all_cases();
    let expected = expected_ids("cell", table.iter().map(|(name, _)| (*name, true)));
    assert_eq!(
        family_ids(&cases, FixtureFamily::Cell),
        expected.iter().map(String::as_str).collect(),
        "every Cell case has its twin"
    );
    for (name, literal) in table {
        let json = case(&cases, &format!("cell.{name}"));
        assert_eq!(json.bytes, literal.as_bytes(), "{}", json.id);
        let cell: WireCell = from_json(literal).unwrap_or_else(|e| panic!("{}: {e}", json.id));
        assert_eq!(to_json(&cell).as_deref(), Ok(literal), "{}", json.id);
        let twin = case(&cases, &format!("cell.{name}.protobuf"));
        assert_eq!(twin_json(&twin), literal, "{}", twin.id);
    }
}

#[test]
fn database_uuid_case_carries_all_sixteen_bytes() {
    let cases = all_cases();
    let db = 0xfedc_ba98_7654_3210_0123_4567_89ab_cdef_u128;
    let json = case(&cases, "cell.database_uuid");
    match from_json::<WireCell>(std::str::from_utf8(&json.bytes).unwrap()) {
        Ok(WireCell::Node(node)) => assert_eq!(node.db, DatabaseId(db)),
        other => panic!("{other:?}"),
    }
    let twin = case(&cases, "cell.database_uuid.protobuf");
    // The protobuf `db` is exactly the 16 network-order bytes.
    match proto::Value::decode(twin.bytes.as_slice()).map(|v| v.kind) {
        Ok(Some(proto::value::Kind::Node(node))) => {
            assert_eq!(node.db, db.to_be_bytes().to_vec());
            assert_eq!(node.db.len(), 16);
        }
        other => panic!("{other:?}"),
    }
}

// ---- the Error family --------------------------------------------------------------------------

/// No wildcard: a new `WireErrorCode` fails to compile here until its `<name>` is listed.
fn error_name(code: WireErrorCode) -> &'static str {
    use WireErrorCode::*;
    match code {
        SyntaxError => "syntax_error",
        UnsupportedStatement => "unsupported_statement",
        UnsupportedVersion => "unsupported_version",
        ResourceLimit => "resource_limit",
        UndefinedVariable => "undefined_variable",
        UnknownFunction => "unknown_function",
        InvalidQuery => "invalid_query",
        UnknownParameter => "unknown_parameter",
        InvalidArgument => "invalid_argument",
        TypeError => "type_error",
        DdlRequiresAutoCommit => "ddl_requires_auto_commit",
        RequestTooLarge => "request_too_large",
        WriteTooLarge => "write_too_large",
        ArithmeticOverflow => "arithmetic_overflow",
        CapacityError => "capacity_error",
        Cancelled => "cancelled",
        DeadlineExceeded => "deadline_exceeded",
        Busy => "busy",
        DatabaseBusy => "database_busy",
        SchedulerAlreadyRunning => "scheduler_already_running",
        SchedulerPanicked => "scheduler_panicked",
        AlreadyServing => "already_serving",
        InvalidConfiguration => "invalid_configuration",
        UnsupportedFile => "unsupported_file",
        MigrationRequired => "migration_required",
        IoError => "io_error",
        CodecError => "codec_error",
        Corruption => "corruption",
        NodeNotFound => "node_not_found",
        EdgeNotFound => "edge_not_found",
        MissingEndpoint => "missing_endpoint",
        NodeHasEdges => "node_has_edges",
        IndexEncodingError => "index_encoding_error",
        IndexAlreadyExists => "index_already_exists",
        IndexNotFound => "index_not_found",
        IndexJobNotFound => "index_job_not_found",
        InternalError => "internal_error",
        ResponseBufferOverflow => "response_buffer_overflow",
        SchedulerStopped => "scheduler_stopped",
        StorageUnavailable => "storage_unavailable",
        NotPermitted => "not_permitted",
        OutcomeUnknown => "outcome_unknown",
    }
}

/// Enumerated apart from the producer: protobuf codes 1..=42 mirror the codes in order
/// (`grax.proto:384-386`).
fn every_error_code() -> Vec<WireErrorCode> {
    (1..)
        .map_while(|n| proto::ErrorCode::try_from(n).ok())
        .map(|code| proto::proto_error_code_to_wire(code).unwrap())
        .collect()
}

fn error_detail(case: &FixtureCase) -> proto::ErrorDetail {
    proto::ErrorDetail::decode(case.bytes.as_slice()).unwrap_or_else(|e| panic!("{}: {e}", case.id))
}

/// The fold every pinned error id must give.
fn public_failure(code: WireErrorCode) -> ConsumerFailure {
    ConsumerFailure {
        code,
        message: ErrorCode::from(code).public_message().to_owned(),
        partial_plan: None,
    }
}

#[test]
fn every_error_code_has_a_json_case_and_a_twin() {
    let codes = every_error_code();
    assert_eq!(codes.len(), 42);
    let cases = all_cases();
    let mut names: Vec<String> = codes
        .iter()
        .map(|code| error_name(*code).to_owned())
        .collect();
    names.push("deadline_exceeded_with_partial_plan".to_owned());
    let expected = expected_ids("error", names.iter().map(|name| (name.as_str(), true)));
    assert_eq!(
        family_ids(&cases, FixtureFamily::Error),
        expected.iter().map(String::as_str).collect(),
        "one JSON case and one twin per code"
    );
    for code in codes {
        let failure = public_failure(code);
        let json = case(&cases, &format!("error.{}", error_name(code)));
        let response =
            decode_error_response(&json.bytes).unwrap_or_else(|e| panic!("{}: {e}", json.id));
        assert_eq!(
            (response.code, &response.message, &response.partial_plan),
            (code, &failure.message, &None),
            "{}",
            json.id
        );
        let twin = case(&cases, &format!("error.{}.protobuf", error_name(code)));
        let detail = error_detail(&twin);
        let twin_code = proto::ErrorCode::try_from(detail.code)
            .map_err(|_| WireError::UnknownEnum)
            .and_then(proto::proto_error_code_to_wire);
        assert_eq!(
            (
                detail.format_version,
                twin_code,
                &detail.message,
                &detail.partial_plan
            ),
            (WIRE_VERSION.0, Ok(code), &failure.message, &None),
            "{}",
            twin.id
        );
    }
}

#[test]
fn pinned_error_ids_fold_to_their_public_failure() {
    // grax-server/tests/phase5_fixture_corpus.rs:265, :315, :384 and their twins :686, :717, :767.
    let cases = all_cases();
    for code in [
        WireErrorCode::SyntaxError,
        WireErrorCode::UnsupportedVersion,
        WireErrorCode::InvalidArgument,
    ] {
        let json = case(&cases, &format!("error.{}", error_name(code)));
        let folded = decode_error_response(&json.bytes)
            .map_err(|e| format!("{e}"))
            .and_then(|response| consume_json_failure(response).map_err(|e| format!("{e:?}")));
        assert_eq!(folded, Ok(public_failure(code)), "{}", json.id);
        let twin = case(&cases, &format!("error.{}.protobuf", error_name(code)));
        assert_eq!(
            consume_proto_failure(&error_detail(&twin)),
            Ok(public_failure(code)),
            "{}",
            twin.id
        );
    }
}

#[test]
fn tier_three_error_files_are_reproduced_byte_for_byte() {
    // bench/claim-surface-inventory.json:190262-190355: each record's sentence is the whole file.
    let anchors: [(&str, &[u8]); 6] = [
        (
            "error.unsupported_file",
            br#"{"format_version":3,"code":"UNSUPPORTED_FILE","message":"The database file layout is unsupported."}"#,
        ),
        (
            "error.unsupported_file.protobuf",
            b"\x08\x03\x10\x18\x1a\x28The database file layout is unsupported.",
        ),
        (
            "error.unsupported_statement",
            br#"{"format_version":3,"code":"UNSUPPORTED_STATEMENT","message":"The statement uses an unsupported feature."}"#,
        ),
        (
            "error.unsupported_statement.protobuf",
            b"\x08\x03\x10\x02\x1a\x2aThe statement uses an unsupported feature.",
        ),
        (
            "error.unsupported_version",
            br#"{"format_version":3,"code":"UNSUPPORTED_VERSION","message":"The wire format version is not supported."}"#,
        ),
        (
            "error.unsupported_version.protobuf",
            b"\x08\x03\x10\x03\x1a\x29The wire format version is not supported.",
        ),
    ];
    let lengths: Vec<usize> = anchors.iter().map(|(_, bytes)| bytes.len()).collect();
    assert_eq!(lengths, [99, 46, 106, 48, 103, 47], "the recorded lengths");
    let cases = all_cases();
    for (id, bytes) in anchors {
        assert_eq!(case(&cases, id).bytes, bytes, "{id}");
    }
}

// ---- the Response and NDJSON families ----------------------------------------------------------

fn row_batch_body(case: &FixtureCase) -> row_batch::Body {
    let batch =
        RowBatch::decode(case.bytes.as_slice()).unwrap_or_else(|e| panic!("{}: {e}", case.id));
    assert_eq!(batch.format_version, WIRE_VERSION.0, "{}", case.id);
    // grpc.rs frames every unary and stream `RowBatch` with no outer handle.
    assert!(batch.handle.is_none(), "{}", case.id);
    batch.body.unwrap_or_else(|| panic!("{}: no body", case.id))
}

fn ndjson_record(case: &FixtureCase) -> WireNdjsonRecord {
    from_json(std::str::from_utf8(&case.bytes).unwrap())
        .unwrap_or_else(|e| panic!("{}: {e}", case.id))
}

#[test]
fn pinned_response_and_ndjson_ids_hold_their_semantics() {
    let cases = all_cases();
    let body = |id: &str| {
        decode_response(&case(&cases, id).bytes)
            .unwrap_or_else(|e| panic!("{id}: {e}"))
            .body
    };
    // phase5_fixture_corpus.rs:166-188: the body of `RETURN 1 AS n`, JSON only.
    assert_eq!(
        body("response.rows"),
        WireResponseBody::Rows {
            columns: vec!["n".to_owned()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: WireStats { rows_returned: 1 },
        }
    );
    assert!(!cases.iter().any(|c| c.id == "response.rows.protobuf"));
    // :345-351, :845-851.
    assert_eq!(body("response.committed"), WireResponseBody::Committed);

    // :215-231.
    assert_eq!(
        ndjson_record(&case(&cases, "ndjson.header")),
        WireNdjsonRecord::Header(WireNdjsonHeader {
            format_version: WireVersion::CURRENT,
            columns: vec!["n".to_owned()],
        })
    );
    assert_eq!(
        ndjson_record(&case(&cases, "ndjson.row")),
        WireNdjsonRecord::Row(WireNdjsonRow {
            values: vec![WireCell::Int(1)],
        })
    );
    // :563-580.
    match row_batch_body(&case(&cases, "ndjson.header.protobuf")) {
        row_batch::Body::Header(header) => assert_eq!(header.columns, ["n"]),
        other => panic!("{other:?}"),
    }
    match row_batch_body(&case(&cases, "ndjson.row.protobuf")) {
        row_batch::Body::Rows(rows) => {
            let rows: Vec<Vec<WireCell>> = rows
                .rows
                .iter()
                .map(|row| proto::row_to_wire_cells(row).unwrap())
                .collect();
            assert_eq!(rows, [[WireCell::Int(1)]]);
        }
        other => panic!("{other:?}"),
    }

    // :195 (comment): a clean terminal with `rows_returned: 3`.
    let clean = Ok(TerminalFoldOutcome::Terminal(ConsumerTerminal::Clean {
        rows_returned: 3,
    }));
    match ndjson_record(&case(&cases, "ndjson.terminal_clean")) {
        WireNdjsonRecord::Terminal(envelope) => {
            assert_eq!(fold_terminal_envelope(envelope), clean)
        }
        other => panic!("{other:?}"),
    }
    match row_batch_body(&case(&cases, "ndjson.terminal_clean.protobuf")) {
        row_batch::Body::Terminal(envelope) => {
            assert_eq!(consume_proto_terminal(&envelope), clean)
        }
        other => panic!("{other:?}"),
    }
}

type BodyKind = fn(&row_batch::Body) -> bool;

#[test]
fn response_and_ndjson_cases_decode_with_their_twins() {
    let cases = all_cases();
    // (name, the twin's body kind; `None` for `rows`, which is never unary)
    let twins: [(&str, Option<BodyKind>); 6] = [
        (
            "committed",
            Some(|b| matches!(b, row_batch::Body::Committed(_))),
        ),
        ("ddl", Some(|b| matches!(b, row_batch::Body::DdlResult(_)))),
        ("plan", Some(|b| matches!(b, row_batch::Body::Plan(_)))),
        ("rows", None),
        (
            "write",
            Some(|b| matches!(b, row_batch::Body::WriteResult(_))),
        ),
        (
            "plan_with_args",
            Some(|b| matches!(b, row_batch::Body::Plan(_))),
        ),
    ];
    let expected = expected_ids(
        "response",
        twins.iter().map(|(name, kind)| (*name, kind.is_some())),
    );
    assert_eq!(
        family_ids(&cases, FixtureFamily::Response),
        expected.iter().map(String::as_str).collect()
    );
    let expected = expected_ids(
        "ndjson",
        ["header", "row", "terminal_clean"]
            .map(|name| (name, true))
            .into_iter(),
    );
    assert_eq!(
        family_ids(&cases, FixtureFamily::Ndjson),
        expected.iter().map(String::as_str).collect()
    );

    // spec/wire-format.md :412, :365, :370 verbatim; then `write`.
    let literals = [
        (
            "response.ddl",
            r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"ddl","job_id":0,"index_id":0,"generation":0,"state":"building"}}"#,
        ),
        (
            "response.plan",
            r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":0,"name":"Create","args":[],"children":[{"id":1,"name":"Unit","args":[],"children":[],"profile":{"rows":1,"work":0,"time_coarse":"458"}}],"profile":{"rows":1,"work":0,"time_coarse":"294750"}}]}}}"#,
        ),
        (
            "response.committed",
            r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"committed"}}"#,
        ),
        (
            "response.write",
            r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"write","columns":["created"],"rows":[[1]],"stats":{"rows_returned":1}}}"#,
        ),
    ];
    for (id, literal) in literals {
        assert_eq!(case(&cases, id).bytes, literal.as_bytes(), "{id}");
    }

    for (name, kind) in twins {
        let json = case(&cases, &format!("response.{name}"));
        let response = decode_response(&json.bytes).unwrap_or_else(|e| panic!("{}: {e}", json.id));
        // The consumer fold also checks the plan's uniform profile and canonical `time_coarse`.
        assert!(consume_json_response(response).is_ok(), "{}", json.id);
        if let Some(kind) = kind {
            let twin = case(&cases, &format!("response.{name}.protobuf"));
            assert!(kind(&row_batch_body(&twin)), "{}", twin.id);
        }
    }
}

// ---- the Health and Admin families ------------------------------------------------------------

/// Tier-3 `health/capability_populated.json`, the whole file; copied from `HEALTH_FIXTURE` in
/// `tests/health_capabilities.rs`.
const HEALTH_POPULATED: &str = r#"{"format_version":3,"state":"running","active_reads":1,"active_writes":0,"read_queue_depth":2,"reserved_bytes":4096,"scheduler_id":7,"config_fingerprint":3735928559,"capabilities":{"format_version":3,"entries":[{"id":"cap.fixture.example","metadata":{"reserved":{"example":"fixture"}}}]},"storage_engine":"rocksdb","schema_version":5,"build_version":"0.1.0","storage_health":{"state":"unknown","observed_state":"healthy","observed_age_ms":9007199254740993,"background_errors":9007199254740993},"memory_pressure":"pressured","readiness":"not_ready","reasons":["storage_unknown","maintenance","stalled","memory_pressure"],"generation":9007199254740993,"holds":[{"reason":"stalled","condition_observed":"unknown","remaining_ms":9007199254740993}]}"#;

type Decodes = fn(&[u8]) -> bool;

#[test]
fn health_and_admin_cases_decode_with_their_twins() {
    let cases = all_cases();
    let health = [("capability_default", 0), ("capability_populated", 1)];
    let expected = expected_ids(
        "health",
        health
            .iter()
            .map(|(name, _)| (*name, true))
            .chain([("readiness_populated", false)]),
    );
    assert_eq!(
        family_ids(&cases, FixtureFamily::Health),
        expected.iter().map(String::as_str).collect()
    );
    // (name, decoder); only the schema has a `grax.v1` message, so only it has a twin.
    let admin: [(&str, Decodes); 12] = [
        ("backup_request", |b| decode_backup_request(b).is_ok()),
        ("backup_report", |b| decode_backup_report(b).is_ok()),
        ("compaction_request", |b| {
            decode_compaction_request(b).is_ok()
        }),
        ("compaction_report_completed", |b| {
            decode_compaction_report(b).is_ok()
        }),
        ("compaction_report_stopped", |b| {
            decode_compaction_report(b).is_ok()
        }),
        ("operation_refusal_busy_reads", |b| {
            decode_operation_refusal(b).is_ok()
        }),
        ("operation_refusal_failed", |b| {
            decode_operation_refusal(b).is_ok()
        }),
        ("index_ddl_request", |b| decode_index_ddl_request(b).is_ok()),
        ("index_job", |b| decode_index_job(b).is_ok()),
        ("index_job_failed", |b| decode_index_job(b).is_ok()),
        ("index_list", |b| decode_index_list(b).is_ok()),
        ("schema", |b| decode_schema_response(b).is_ok()),
    ];
    let expected = expected_ids(
        "admin",
        admin.iter().map(|(name, _)| (*name, *name == "schema")),
    );
    assert_eq!(
        family_ids(&cases, FixtureFamily::Admin),
        expected.iter().map(String::as_str).collect()
    );

    // W6a's default health document, then spec/wire-format.md :384, :425, :486, :517 verbatim.
    let literals = [
        (
            "health.capability_default",
            r#"{"format_version":3,"state":"running","active_reads":1,"active_writes":0,"read_queue_depth":2,"reserved_bytes":4096,"scheduler_id":7,"config_fingerprint":3735928559,"capabilities":{"format_version":3,"entries":[]},"storage_engine":"rocksdb","schema_version":5,"build_version":"0.1.0","storage_health":{"state":"unknown"},"memory_pressure":"unknown","readiness":"not_ready","reasons":["storage_unknown","memory_pressure"],"generation":1,"holds":[]}"#,
        ),
        ("health.capability_populated", HEALTH_POPULATED),
        (
            "admin.backup_request",
            r#"{"format_version":3,"label":"nightly-1"}"#,
        ),
        (
            "admin.backup_report",
            r#"{"format_version":3,"database_id":"00000000000000000000000000001234","commit_seq":9007199254740993,"schema_version":5,"size_bytes":1048576,"method":"online","shares_files":true,"files_linked":7,"files_copied":2,"new_table_file_observed":false,"elapsed_ms":40,"lane_held_ms":3}"#,
        ),
        ("admin.compaction_request", r#"{"format_version":3}"#),
        (
            "admin.compaction_report_completed",
            r#"{"format_version":3,"end":"completed","work":"performed","waited_ms":12,"duration_ms":9007199254740993,"reclaimable_estimate_bytes":{"status":"available","bytes":4096},"pending_compaction_bytes":{"status":"unavailable"},"disk_headroom_bytes":{"status":"failed"},"cancellation":"before_each_step"}"#,
        ),
        (
            "admin.compaction_report_stopped",
            r#"{"format_version":3,"end":"stopped","files_changed":"unknown","waited_ms":12,"duration_ms":9007199254740993,"reclaimable_estimate_bytes":{"status":"available","bytes":4096},"pending_compaction_bytes":{"status":"unavailable"},"disk_headroom_bytes":{"status":"failed"},"cancellation":"before_each_step"}"#,
        ),
        (
            "health.readiness_populated",
            r#"{"format_version":3,"readiness":"not_ready","reasons":["maintenance","stalled","memory_pressure"],"holds":[{"reason":"stalled","condition_observed":"absent","remaining_ms":9007199254740993},{"reason":"memory_pressure","condition_observed":"unknown","remaining_ms":4000}],"generation":9007199254740993}"#,
        ),
        (
            "admin.operation_refusal_busy_reads",
            r#"{"format_version":3,"refusal":"busy_reads","writer_age":{"status":"absent"},"oldest_read_age":{"status":"present","age_ms":9007199254740993}}"#,
        ),
        (
            "admin.operation_refusal_failed",
            r#"{"format_version":3,"refusal":"failed","code":"IO_ERROR"}"#,
        ),
        (
            "admin.index_ddl_request",
            r#"{"label":"Person","property":"name","format_version":3}"#,
        ),
        (
            "admin.index_job",
            r#"{"format_version":3,"job_id":0,"kind":"create","index_id":0,"generation":0,"label":"Person","property":"name","state":"online","progress":"3"}"#,
        ),
        (
            "admin.index_list",
            r#"{"format_version":3,"indexes":[{"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}]}"#,
        ),
        (
            "admin.schema",
            r#"{"format_version":3,"labels":["Person"],"relationship_types":["KNOWS"],"property_keys":["name","age"]}"#,
        ),
    ];
    for (id, literal) in literals {
        assert_eq!(case(&cases, id).bytes, literal.as_bytes(), "{id}");
    }

    for (name, entries) in health {
        let json = case(&cases, &format!("health.{name}"));
        let document =
            decode_health_response(&json.bytes).unwrap_or_else(|e| panic!("{}: {e}", json.id));
        assert_eq!(
            document.capabilities.entries().len(),
            entries,
            "{}",
            json.id
        );
        let twin = case(&cases, &format!("health.{name}.protobuf"));
        let message = proto::HealthResponse::decode(twin.bytes.as_slice())
            .unwrap_or_else(|e| panic!("{}: {e}", twin.id));
        let document =
            proto::proto_health_to_wire(&message).unwrap_or_else(|e| panic!("{}: {e}", twin.id));
        assert_eq!(
            document.capabilities.entries().len(),
            entries,
            "{}",
            twin.id
        );
    }
    for (name, decodes) in admin {
        let json = case(&cases, &format!("admin.{name}"));
        assert!(decodes(&json.bytes), "{}", json.id);
    }
    let twin = case(&cases, "admin.schema.protobuf");
    let schema = proto::SchemaResponse::decode(twin.bytes.as_slice())
        .unwrap_or_else(|e| panic!("{}: {e}", twin.id));
    assert_eq!(schema.format_version, WIRE_VERSION.0, "{}", twin.id);
    assert_eq!(schema.labels, ["Person"], "{}", twin.id);
    assert_eq!(schema.property_keys, ["name", "age"], "{}", twin.id);
}

#[test]
fn health_capability_populated_is_the_tier_three_file() {
    assert_eq!(HEALTH_POPULATED.len(), 744, "the whole file");
    let cases = all_cases();
    assert_eq!(
        case(&cases, "health.capability_populated").bytes,
        HEALTH_POPULATED.as_bytes()
    );
}

// ---- the Control documents and streams --------------------------------------------------------

/// Decodes one encoding of a document and re-encodes it as JSON, for comparison with a literal.
type Renders = fn(&[u8]) -> String;

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap()
}

fn json_of<T: serde::Serialize>(document: Result<T, WireError>) -> String {
    to_json(&document.unwrap_or_else(|e| panic!("{e}"))).unwrap()
}

fn decoded<M: Message + Default>(bytes: &[u8]) -> M {
    M::decode(bytes).unwrap_or_else(|e| panic!("{e}"))
}

/// The NDJSON read-fold input: one record per newline-terminated line.
fn stream_records(case: &FixtureCase) -> Vec<WireNdjsonRecord> {
    let body = text(&case.bytes)
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("{}: no final newline", case.id));
    body.split('\n')
        .map(|line| {
            // `from_json` tolerates surrounding whitespace; the encoder emits none.
            assert_eq!(line, line.trim(), "{}: padded line", case.id);
            from_json(line).unwrap_or_else(|e| panic!("{}: {e}", case.id))
        })
        .collect()
}

/// The request handle `00 11 … ff` of the Request family, which the terminals echo.
const REQUEST_HANDLE: &str = "ABEiM0RVZneImaq7zN3u_w";

fn request_handle() -> Option<WireQueryHandle> {
    Some(from_json(&format!("\"{REQUEST_HANDLE}\"")).unwrap())
}

const UNCLAMPED: Option<WireEffectiveDeadline> = Some(WireEffectiveDeadline {
    timeout_ms: 5000,
    clamped: false,
});

#[test]
fn control_documents_decode_with_their_twins() {
    let cases = all_cases();
    // (name, literal, JSON renderer, twin renderer): spec :242 and :251 verbatim for the cancel
    // documents; the requested deadline has no protobuf conversion, so no twin; the query handle
    // is twinned.
    let documents: [(&str, &str, Renders, Option<Renders>); 7] = [
        (
            "query_handle",
            r#""ABEiM0RVZneImaq7zN3u_w""#,
            |b| json_of(from_json::<WireQueryHandle>(text(b))),
            Some(|b| json_of(proto::proto_query_handle_to_wire(&decoded(b)))),
        ),
        (
            "cancel_request",
            r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","control":{"reserved":{}}}"#,
            |b| json_of(decode_cancel_request(b)),
            Some(|b| json_of(proto::proto_to_cancel_request(&decoded(b)))),
        ),
        (
            "cancel_response",
            r#"{"format_version":3}"#,
            |b| json_of(from_json::<WireCancelResponse>(text(b))),
            Some(|b| json_of(proto::proto_to_cancel_response(&decoded(b)))),
        ),
        (
            "deadline_requested",
            r#"{"timeout_ms":5000}"#,
            |b| json_of(from_json::<WireRequestedDeadline>(text(b))),
            None,
        ),
        (
            "deadline_effective",
            r#"{"timeout_ms":5000,"clamped":false}"#,
            |b| json_of(from_json::<WireEffectiveDeadline>(text(b))),
            Some(|b| json_of(Ok(proto::proto_effective_deadline_to_wire(&decoded(b))))),
        ),
        (
            "deadline_clamped",
            r#"{"timeout_ms":30000,"clamped":true}"#,
            |b| json_of(from_json::<WireEffectiveDeadline>(text(b))),
            Some(|b| json_of(Ok(proto::proto_effective_deadline_to_wire(&decoded(b))))),
        ),
        (
            "capability_advertisement",
            r#"{"format_version":3,"entries":[{"id":"cap.fixture.example","metadata":{"reserved":{"example":"fixture"}}}]}"#,
            |b| json_of(from_json::<WireCapabilityAdvertisement>(text(b))),
            Some(|b| json_of(proto::proto_to_capability_advertisement(&decoded(b)))),
        ),
    ];
    let present = r#""handle":"ABEiM0RVZneImaq7zN3u_w","effective_deadline":{"timeout_ms":5000,"clamped":false}"#;
    let reason = |reason: &str| {
        format!(
            r#"{{"format_version":3,{present},"body":{{"kind":"reason","reason":"{reason}","stats":{{"rows_returned":1}}}}}}"#
        )
    };
    let terminals = [
        (
            "terminal_clean",
            r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"clean","stats":{"rows_returned":3}}}"#.to_owned(),
        ),
        (
            "terminal_error",
            format!(
                r#"{{"format_version":3,{present},"body":{{"kind":"error","code":"INTERNAL_ERROR","message":"An internal error occurred."}}}}"#
            ),
        ),
        ("terminal_reason_administrative_termination", reason("administrative_termination")),
        ("terminal_reason_cancelled", reason("cancelled")),
        ("terminal_reason_commit_critical", reason("commit_critical")),
        ("terminal_reason_deadline", reason("deadline")),
        ("terminal_reason_disconnect", reason("disconnect")),
    ];

    // The boundary and version cases and the `.ndjson` streams are outside this set; a stream twin
    // would be a `.pb` and so would show up here.
    let names = documents
        .iter()
        .map(|(name, _, _, twin)| (*name, twin.is_some()))
        .chain(terminals.iter().map(|(name, _)| (*name, true)));
    let expected = expected_ids("control", names);
    let documents_ids: BTreeSet<&str> = family_ids(&cases, FixtureFamily::Control)
        .into_iter()
        .filter(|id| {
            !CONTROL_PREFIXES
                .iter()
                .any(|p| id.starts_with(&format!("control.{p}")))
        })
        .filter(|id| !case(&cases, id).path.ends_with(".ndjson"))
        .collect();
    assert_eq!(documents_ids, expected.iter().map(String::as_str).collect());

    for (name, literal, json, twin) in documents {
        let document = case(&cases, &format!("control.{name}"));
        assert_eq!(text(&document.bytes), literal, "{}", document.id);
        assert_eq!(json(&document.bytes), literal, "{} decoded", document.id);
        if let Some(twin) = twin {
            let id = format!("control.{name}.protobuf");
            assert_eq!(twin(&case(&cases, &id).bytes), literal, "{id}");
        }
    }
    for (name, literal) in terminals {
        let envelope = case(&cases, &format!("control.{name}"));
        assert_eq!(text(&envelope.bytes), literal, "{}", envelope.id);
        let decoded_json = json_of(decode_terminal_envelope(&envelope.bytes));
        assert_eq!(decoded_json, literal, "{} decoded", envelope.id);
        let twin = case(&cases, &format!("control.{name}.protobuf"));
        let twin_json = json_of(proto::proto_to_terminal_envelope(&decoded(&twin.bytes)));
        assert_eq!(twin_json, literal, "{}", twin.id);
    }
}

#[test]
fn control_deadline_clamped_is_thirty_seconds_clamped() {
    // phase5_fixture_corpus.rs:392-397 (comment): the corpus's 30,000 ms clamped example.
    let pinned = WireEffectiveDeadline {
        timeout_ms: 30_000,
        clamped: true,
    };
    let cases = all_cases();
    let json = case(&cases, "control.deadline_clamped");
    assert_eq!(
        from_json::<WireEffectiveDeadline>(text(&json.bytes)),
        Ok(pinned)
    );
    let twin = case(&cases, "control.deadline_clamped.protobuf");
    let twin = proto::EffectiveDeadline::decode(twin.bytes.as_slice()).unwrap();
    assert_eq!(proto::proto_effective_deadline_to_wire(&twin), pinned);
}

fn public_internal_error() -> ConsumerFailure {
    let code = WireErrorCode::InternalError;
    ConsumerFailure {
        code,
        message: ErrorCode::from(code).public_message().to_owned(),
        partial_plan: None,
    }
}

#[test]
fn control_streams_fold_to_their_read_outcomes() {
    let rows = |count: i64, reason| ReadOutcome::Outcome {
        outcome: ConsumerOutcome::Rows {
            columns: vec!["n".to_owned()],
            rows: (1..=count).map(|n| vec![WireCell::Int(n)]).collect(),
            rows_returned: count as u64,
        },
        reason,
        handle: request_handle(),
        effective_deadline: UNCLAMPED,
    };
    use WireTerminalReason::{
        AdministrativeTermination, Cancelled, CommitCritical, Deadline, Disconnect,
    };
    let streams = [
        ("stream_clean", rows(2, None)),
        ("stream_empty_rows", rows(0, None)),
        (
            "stream_mid_stream_error",
            ReadOutcome::Failure {
                failure: public_internal_error(),
                handle: request_handle(),
                effective_deadline: UNCLAMPED,
            },
        ),
        (
            "stream_reason_administrative_termination",
            rows(1, Some(AdministrativeTermination)),
        ),
        ("stream_reason_cancelled", rows(1, Some(Cancelled))),
        (
            "stream_reason_commit_critical",
            rows(1, Some(CommitCritical)),
        ),
        ("stream_reason_deadline", rows(1, Some(Deadline))),
        ("stream_reason_disconnect", rows(1, Some(Disconnect))),
    ];
    let cases = all_cases();
    let stream_ids: BTreeSet<&str> = cases
        .iter()
        .filter(|c| c.family == FixtureFamily::Control && c.path.ends_with(".ndjson"))
        .map(|c| c.id.as_str())
        .collect();
    let expected: BTreeSet<String> = streams
        .iter()
        .map(|(name, _)| format!("control.{name}"))
        .collect();
    assert_eq!(stream_ids, expected.iter().map(String::as_str).collect());
    for (name, outcome) in streams {
        let stream = case(&cases, &format!("control.{name}"));
        assert_eq!(stream.path, format!("control/{name}.ndjson"));
        let folded = consume_json_ndjson_read(stream_records(&stream));
        assert_eq!(folded, Ok(outcome), "{}", stream.id);
    }
}

#[test]
fn control_stream_mid_stream_error_is_an_in_band_error_terminal() {
    let cases = all_cases();
    let stream = case(&cases, "control.stream_mid_stream_error");
    let literal = concat!(
        r#"{"kind":"header","format_version":3,"columns":["n"]}"#,
        "\n",
        r#"{"kind":"row","values":[1]}"#,
        "\n",
        r#"{"kind":"terminal","format_version":3,"handle":"ABEiM0RVZneImaq7zN3u_w","effective_deadline":{"timeout_ms":5000,"clamped":false},"body":{"kind":"error","code":"INTERNAL_ERROR","message":"An internal error occurred."}}"#,
        "\n",
    );
    assert_eq!(text(&stream.bytes), literal);

    // phase5_fixture_corpus.rs:430-432 (comment): header, at least one row, then an in-band
    // `Terminal{Error}` record.
    let records = stream_records(&stream);
    let [WireNdjsonRecord::Header(_), middle @ .., WireNdjsonRecord::Terminal(terminal)] =
        records.as_slice()
    else {
        panic!("{records:?}");
    };
    assert!(!middle.is_empty(), "no row before the terminal");
    assert!(
        middle.iter().all(|r| matches!(r, WireNdjsonRecord::Row(_))),
        "{middle:?}"
    );
    assert!(
        matches!(terminal.body, WireTerminalBody::Error { .. }),
        "{terminal:?}"
    );
    match consume_json_ndjson_read(records) {
        Ok(ReadOutcome::Failure { failure, .. }) => assert_eq!(failure, public_internal_error()),
        other => panic!("{other:?}"),
    }
}

// ---- the unsupported-version cases --------------------------------------------------------------

/// Accepted, or refused with the error's `Debug` spelling: `"UnsupportedVersion"` for both
/// `WireError` and `ConsumerError`.
fn refusal<T, E: std::fmt::Debug>(decoded: Result<T, E>) -> Result<(), String> {
    decoded.map(|_| ()).map_err(|e| format!("{e:?}"))
}

type Refuses = fn(&[u8]) -> Result<(), String>;

/// `(class, the valid case it rewrites, the class's strict decoder)`: every in-crate decoder that
/// refuses a version other than `CURRENT`.
const JSON_VERSIONED: [(&str, &str, Refuses); 19] = [
    ("request", "request.mode_read", |b| {
        refusal(decode_request(b))
    }),
    ("response", "response.committed", |b| {
        refusal(decode_response(b))
    }),
    ("error_response", "error.invalid_argument", |b| {
        refusal(decode_error_response(b))
    }),
    ("terminal_envelope", "control.terminal_clean", |b| {
        refusal(decode_terminal_envelope(b))
    }),
    ("cancel_request", "control.cancel_request", |b| {
        refusal(decode_cancel_request(b))
    }),
    (
        "capability_advertisement",
        "control.capability_advertisement",
        |b| refusal(from_json::<WireCapabilityAdvertisement>(text(b))),
    ),
    ("health_response", "health.capability_populated", |b| {
        refusal(decode_health_response(b))
    }),
    ("readiness_response", "health.readiness_populated", |b| {
        refusal(decode_readiness_response(b))
    }),
    ("index_ddl_request", "admin.index_ddl_request", |b| {
        refusal(decode_index_ddl_request(b))
    }),
    ("index_job", "admin.index_job", |b| {
        refusal(decode_index_job(b))
    }),
    ("index_list", "admin.index_list", |b| {
        refusal(decode_index_list(b))
    }),
    ("schema_response", "admin.schema", |b| {
        refusal(decode_schema_response(b))
    }),
    ("ndjson_header", "ndjson.header", |b| {
        refusal(from_json::<WireNdjsonRecord>(text(b)))
    }),
    ("ndjson_terminal", "ndjson.terminal_clean", |b| {
        refusal(from_json::<WireNdjsonRecord>(text(b)))
    }),
    (
        "operation_refusal",
        "admin.operation_refusal_busy_reads",
        |b| refusal(decode_operation_refusal(b)),
    ),
    ("compaction_request", "admin.compaction_request", |b| {
        refusal(decode_compaction_request(b))
    }),
    (
        "compaction_report",
        "admin.compaction_report_completed",
        |b| refusal(decode_compaction_report(b)),
    ),
    ("backup_request", "admin.backup_request", |b| {
        refusal(decode_backup_request(b))
    }),
    ("backup_report", "admin.backup_report", |b| {
        refusal(decode_backup_report(b))
    }),
];

const PROTOBUF_VERSIONED: [(&str, &str, Refuses); 7] = [
    ("response", "response.committed.protobuf", |b| {
        refusal(consume_proto_run(&[decoded(b)]))
    }),
    ("error_response", "error.invalid_argument.protobuf", |b| {
        refusal(consume_proto_failure(&decoded(b)))
    }),
    (
        "terminal_envelope",
        "control.terminal_clean.protobuf",
        |b| refusal(proto::proto_to_terminal_envelope(&decoded(b))),
    ),
    ("cancel_request", "control.cancel_request.protobuf", |b| {
        refusal(proto::proto_to_cancel_request(&decoded(b)))
    }),
    ("cancel_response", "control.cancel_response.protobuf", |b| {
        refusal(proto::proto_to_cancel_response(&decoded(b)))
    }),
    (
        "capability_advertisement",
        "control.capability_advertisement.protobuf",
        |b| refusal(proto::proto_to_capability_advertisement(&decoded(b))),
    ),
    (
        "health_response",
        "health.capability_populated.protobuf",
        |b| refusal(proto::proto_health_to_wire(&decoded(b))),
    ),
];

fn generic_json(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).unwrap()
}

#[test]
fn unsupported_version_json_cases_are_refused_by_their_strict_decoders() {
    let cases = all_cases();
    let mut expected: BTreeSet<String> = JSON_VERSIONED
        .iter()
        .map(|(class, _, _)| format!("control.unsupported_version_{class}"))
        .collect();
    expected.extend(
        PROTOBUF_VERSIONED
            .iter()
            .map(|(class, _, _)| format!("control.unsupported_version_{class}.protobuf")),
    );
    let produced: BTreeSet<String> = family_ids(&cases, FixtureFamily::Control)
        .into_iter()
        .filter(|id| id.starts_with("control.unsupported_version_"))
        .map(str::to_owned)
        .collect();
    assert_eq!(produced, expected);

    for (class, valid, refuses) in JSON_VERSIONED {
        let valid = case(&cases, valid);
        let rewritten = case(&cases, &format!("control.unsupported_version_{class}"));
        assert_eq!(refuses(&valid.bytes), Ok(()), "{}", valid.id);
        assert_eq!(
            refuses(&rewritten.bytes),
            Err("UnsupportedVersion".to_owned()),
            "{}",
            rewritten.id
        );
        // Only the version differs from the valid case.
        let mut document = generic_json(&rewritten.bytes);
        assert_eq!(document["format_version"], 2, "{}", rewritten.id);
        document["format_version"] = 3.into();
        assert_eq!(document, generic_json(&valid.bytes), "{}", rewritten.id);
    }

    // Tripwire (pass plan U-62): spec :217-219 wants every response decoder to refuse this, but no
    // strict JSON cancel-response decoder exists yet, so there is no case. When one lands, this
    // fails, and `control.unsupported_version_cancel_response` must be added.
    assert_eq!(
        from_json::<WireCancelResponse>(r#"{"format_version":1}"#),
        Ok(WireCancelResponse {
            format_version: WireVersion(1)
        })
    );
}

#[test]
fn unsupported_version_protobuf_cases_are_refused_by_their_strict_decoders() {
    let cases = all_cases();
    for (class, valid, refuses) in PROTOBUF_VERSIONED {
        let valid = case(&cases, valid);
        let id = format!("control.unsupported_version_{class}.protobuf");
        let rewritten = case(&cases, &id);
        assert_eq!(refuses(&valid.bytes), Ok(()), "{}", valid.id);
        assert_eq!(
            refuses(&rewritten.bytes),
            Err("UnsupportedVersion".to_owned()),
            "{id}"
        );
        // `format_version` is field 1 of every versioned message, so prost encodes it first.
        let tail = valid.bytes.strip_prefix(b"\x08\x03").expect(&valid.id);
        assert_eq!(rewritten.bytes, [b"\x08\x02", tail].concat(), "{id}");
    }
}

// ---- the non-canonical and bound cases ----------------------------------------------------------

#[test]
fn non_canonical_cases_are_refused_with_their_exact_errors() {
    // (what, text, the canonical spelling of the same value, the refusal); spec :32-59.
    let node = |db: &str, id: &str| {
        format!(r#"{{"$grax":"node","v":{{"db":"{db}","id":"{id}","labels":[],"props":{{}}}}}}"#)
    };
    let db = "00000000000000000000000000001234";
    let table = [
        (
            "base64_unpadded",
            r#"{"$grax":"bytes","v":"SGVsbG8"}"#.to_owned(),
            r#"{"$grax":"bytes","v":"SGVsbG8="}"#.to_owned(),
            WireError::NonCanonicalBase64,
        ),
        (
            "base64_trailing_bits",
            r#"{"$grax":"bytes","v":"SGVsbG9="}"#.to_owned(),
            r#"{"$grax":"bytes","v":"SGVsbG8="}"#.to_owned(),
            WireError::NonCanonicalBase64,
        ),
        (
            "f64_spelling",
            r#"{"$grax":"f64","v":"NaN"}"#.to_owned(),
            r#"{"$grax":"f64","v":"nan"}"#.to_owned(),
            WireError::InvalidEnvelope,
        ),
        (
            "id_leading_zero",
            node(db, "042"),
            node(db, "42"),
            WireError::InvalidEntity,
        ),
        (
            "int_native_unsafe",
            "9007199254740992".to_owned(),
            r#"{"$grax":"int","v":"9007199254740992"}"#.to_owned(),
            WireError::InvalidTaggedInt,
        ),
        (
            "int_tag_leading_zero",
            r#"{"$grax":"int","v":"09007199254740992"}"#.to_owned(),
            r#"{"$grax":"int","v":"9007199254740992"}"#.to_owned(),
            WireError::InvalidTaggedInt,
        ),
        (
            "int_tag_safe",
            r#"{"$grax":"int","v":"1"}"#.to_owned(),
            "1".to_owned(),
            WireError::InvalidTaggedInt,
        ),
        (
            "map_escape_unreserved",
            r#"{"$grax":"map","v":{"plain":1}}"#.to_owned(),
            r#"{"plain":1}"#.to_owned(),
            WireError::InvalidEnvelope,
        ),
        (
            "uuid_uppercase",
            node("0000000000000000000000000000ABCD", "42"),
            node("0000000000000000000000000000abcd", "42"),
            WireError::InvalidEntity,
        ),
    ];
    let cases = all_cases();
    let produced: BTreeSet<&str> = family_ids(&cases, FixtureFamily::Control)
        .into_iter()
        .filter(|id| id.starts_with("control.non_canonical_"))
        .collect();
    let expected: BTreeSet<String> = table
        .iter()
        .map(|(what, ..)| format!("control.non_canonical_{what}"))
        .collect();
    assert_eq!(produced, expected.iter().map(String::as_str).collect());
    for (what, spelling, canonical, error) in table {
        let case = case(&cases, &format!("control.non_canonical_{what}"));
        assert_eq!(text(&case.bytes), spelling, "{}", case.id);
        assert_eq!(from_json::<WireCell>(&spelling), Err(error), "{}", case.id);
        let value = from_json::<WireCell>(&canonical).unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(to_json(&value), Ok(canonical), "{}", case.id);
    }
}

/// Tier 3's entry list (`cap.fixture.0`, `1`, …, in loop order), rebuilt for the byte anchor.
fn tier_three_entries(count: usize) -> String {
    (0..count)
        .map(|i| format!(r#"{{"id":"cap.fixture.{i}","metadata":{{"reserved":{{}}}}}}"#))
        .collect::<Vec<_>>()
        .join(",")
}

#[test]
fn capability_entry_bounds_hold_at_64_and_65() {
    // Rebuilt tier-3 files; sha256 equal to the recorded `source_sha256` (pass plan).
    let tier_three_exact = format!(
        r#"{{"format_version":3,"entries":[{}]}}"#,
        tier_three_entries(64)
    );
    let tier_three_one_over = format!(
        r#"{{"entries":[{}],"format_version":3}}"#,
        tier_three_entries(65)
    );
    assert_eq!(tier_three_exact.len(), 3286, "the recorded sentence_end");
    assert_eq!(tier_three_one_over.len(), 3337, "the recorded sentence_end");
    let advertisement = |bytes: &[u8]| from_json::<WireCapabilityAdvertisement>(text(bytes));

    let cases = all_cases();
    let one_over = case(&cases, "control.bound_capability_entries_one_over");
    assert_eq!(text(&one_over.bytes), tier_three_one_over);
    assert_eq!(
        advertisement(&one_over.bytes),
        Err(WireError::InvalidMetadata)
    );

    // U-61: tier 3's own `exact` is refused (its ids are not byte-sorted, U-39) ...
    assert_eq!(
        advertisement(tier_three_exact.as_bytes()),
        Err(WireError::InvalidMetadata)
    );
    // ... so the produced file is accepted and differs from it in entry order only.
    let exact = case(&cases, "control.bound_capability_entries_exact");
    let decoded = advertisement(&exact.bytes).unwrap_or_else(|e| panic!("{e}"));
    let ids: BTreeSet<String> = decoded
        .entries()
        .iter()
        .map(|entry| to_json(&entry.id).unwrap())
        .collect();
    let expected: BTreeSet<String> = (0..64).map(|i| format!("\"cap.fixture.{i}\"")).collect();
    assert_eq!(ids, expected);
    for entry in decoded.entries() {
        assert_eq!(to_json(&entry.metadata).unwrap(), r#"{"reserved":{}}"#);
    }
    assert_eq!(exact.bytes.len(), tier_three_exact.len());
    assert_ne!(text(&exact.bytes), tier_three_exact);
    let mut sorted = generic_json(tier_three_exact.as_bytes());
    let entries = sorted["entries"].as_array_mut().unwrap();
    entries.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    assert_eq!(generic_json(&exact.bytes), sorted);
}

#[test]
fn cell_depth_bounds_hold_at_64_and_65() {
    // spec :37-40: the top-level cell is depth 0, each list level adds one, and past 64 is refused.
    assert_eq!(MAX_NESTING_DEPTH, 64);
    let nested = |levels: usize| format!("{}1{}", "[".repeat(levels), "]".repeat(levels));
    let cases = all_cases();
    let exact = case(&cases, "control.bound_cell_depth_exact");
    assert_eq!(text(&exact.bytes), nested(64));
    let cell = from_json::<WireCell>(text(&exact.bytes)).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(to_json(&cell).as_deref(), Ok(nested(64).as_str()));
    let one_over = case(&cases, "control.bound_cell_depth_one_over");
    assert_eq!(text(&one_over.bytes), nested(65));
    assert_eq!(
        from_json::<WireCell>(text(&one_over.bytes)),
        Err(WireError::NestingTooDeep)
    );
    // JSON only (F5).
    for id in ["exact", "one_over"].map(|b| format!("control.bound_cell_depth_{b}.protobuf")) {
        assert!(!cases.iter().any(|c| c.id == id), "{id}");
    }
}

#[test]
fn value_byte_bounds_hold_at_the_limit_and_one_over() {
    let cases = all_cases();
    let string = |case: &FixtureCase| match decoded::<proto::Value>(&case.bytes).kind {
        Some(proto::value::Kind::StringValue(s)) => s,
        other => panic!("{}: {other:?}", case.id),
    };
    let exact = case(&cases, "control.bound_value_bytes_exact.protobuf");
    assert_eq!(exact.bytes.len(), MAX_VALUE_BYTES);
    let payload = string(&exact);
    assert_eq!(payload.len(), MAX_VALUE_BYTES - 4);
    assert!(payload
        .bytes()
        .all(|b| b == payload.as_bytes()[0] && b.is_ascii()));
    // Accepted by the request-direction decode, and exactly what the checked encoder emits.
    let cell = proto::value_to_wire_cell(&decoded(&exact.bytes)).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(cell, WireCell::Str(payload.clone()));
    let encoded = proto::wire_cell_to_checked_value(&cell).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(encoded.encode_to_vec(), exact.bytes);

    let one_over = case(&cases, "control.bound_value_bytes_one_over.protobuf");
    assert_eq!(one_over.bytes.len(), MAX_VALUE_BYTES + 1);
    let longer = string(&one_over);
    assert_eq!(longer.strip_prefix(payload.as_str()).map(str::len), Some(1));
    assert_eq!(
        proto::value_to_wire_cell(&decoded(&one_over.bytes)),
        Err(WireError::ValueTooLarge)
    );
    // No checked encoder could have produced it.
    assert_eq!(
        proto::wire_cell_to_checked_value(&WireCell::Str(longer)),
        Err(WireError::ResponseBufferOverflow)
    );
    // Protobuf only.
    for id in ["exact", "one_over"].map(|b| format!("control.bound_value_bytes_{b}")) {
        assert!(!cases.iter().any(|c| c.id == id), "{id}");
    }
}

// ---- producer coverage -------------------------------------------------------------------------

#[test]
fn producer_covers_every_family_twin_and_pinned_id() {
    let cases = all_cases();
    use FixtureFamily::*;
    for family in [
        Request, Value, Cell, Control, Response, Ndjson, Error, Health, Admin,
    ] {
        assert!(cases.iter().any(|c| c.family == family), "{family:?}");
    }

    let bound: BTreeSet<&str> = cases
        .iter()
        .map(|c| c.id.as_str())
        .filter(|id| id.starts_with("control.bound_"))
        .collect();
    let expected = BTreeSet::from([
        "control.bound_capability_entries_exact",
        "control.bound_capability_entries_one_over",
        "control.bound_cell_depth_exact",
        "control.bound_cell_depth_one_over",
        "control.bound_value_bytes_exact.protobuf",
        "control.bound_value_bytes_one_over.protobuf",
    ]);
    assert_eq!(bound, expected);

    // Twinned rows only: the boundary and version cases are outside the twin rule, and so are the
    // Value refusals and the `.ndjson` streams. The query handle is twinned.
    let twinless = [
        "admin.backup_request",
        "admin.backup_report",
        "health.readiness_populated",
        "admin.compaction_request",
        "admin.compaction_report_completed",
        "admin.compaction_report_stopped",
        "admin.operation_refusal_busy_reads",
        "admin.operation_refusal_failed",
        "admin.index_ddl_request",
        "admin.index_job",
        "admin.index_job_failed",
        "admin.index_list",
        "control.deadline_requested",
        "response.rows",
    ];
    let ids: BTreeSet<&str> = cases.iter().map(|c| c.id.as_str()).collect();
    let section_three_six = |id: &str| {
        CONTROL_PREFIXES
            .iter()
            .any(|p| id.starts_with(&format!("control.{p}")))
    };
    for case in cases.iter().filter(|c| !section_three_six(&c.id)) {
        match case.id.strip_suffix(".protobuf") {
            Some(json) => assert!(ids.contains(json), "{} has no JSON sibling", case.id),
            None if case.path.ends_with(".ndjson")
                || case.id.starts_with("value.refuse_")
                || twinless.contains(&case.id.as_str()) =>
            {
                let twin = format!("{}.protobuf", case.id);
                assert!(!ids.contains(twin.as_str()), "{twin} exists");
            }
            None => {
                let twin = format!("{}.protobuf", case.id);
                assert!(ids.contains(twin.as_str()), "{} has no twin", case.id);
            }
        }
    }
    for id in twinless {
        assert!(ids.contains(id), "{id}");
    }

    // The 12 code-pinned ids (phase5_fixture_corpus.rs), the comment-pinned ids (F6) and the 9
    // tier-3 ids (F2); 3 of the 9 (`error.unsupported_version` and its twin,
    // `health.capability_populated`) are already in the first two lists.
    let required = [
        "response.rows",
        "response.committed",
        "ndjson.header",
        "ndjson.row",
        "ndjson.header.protobuf",
        "ndjson.row.protobuf",
        "error.syntax_error",
        "error.unsupported_version",
        "error.invalid_argument",
        "error.syntax_error.protobuf",
        "error.unsupported_version.protobuf",
        "error.invalid_argument.protobuf",
        "ndjson.terminal_clean",
        "control.deadline_clamped",
        "control.stream_mid_stream_error",
        "health.capability_default",
        "health.capability_populated",
        "error.unsupported_file",
        "error.unsupported_file.protobuf",
        "error.unsupported_statement",
        "error.unsupported_statement.protobuf",
        "control.bound_capability_entries_exact",
        "control.bound_capability_entries_one_over",
    ];
    for id in required {
        assert!(ids.contains(id), "{id}");
    }
}
