//! Criterion 1a (story W6a-1; pieces 1a-i and 1a-ii under E1): the producer invariants over every
//! case `all_cases()` returns, and the Request, Value and Cell families' own coverage.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::DatabaseId;
use grax_wire::fixtures::{all_cases, FixtureCase, FixtureEncoding, FixtureFamily};
use grax_wire::proto::{self, RunRequest};
use grax_wire::{
    decode_request, from_json, to_json, WireCell, WireError, WireExecutionMode,
    WireFramingPreference, WireQueryHandle, WireRequestedDeadline, WireValue, WIRE_VERSION,
};
use prost::Message;

// ---- the naming rule (division §3.2) -----------------------------------------------------------

/// Copied from `grax-testkit/src/fixtures.rs:27-47`, reversed (division §3.1 copy rule).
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

/// Reserved for the §3.6 boundary and version cases, which live in the Control family only.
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
    // Division §3.4: only `.ndjson` streams end with the newline `encode_ndjson_record` emits.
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

// ---- the Request family (division §3.3) --------------------------------------------------------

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

// ---- the Value and Cell families (division §3.3, §3.6) -----------------------------------------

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
