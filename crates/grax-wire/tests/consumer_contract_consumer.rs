//! Criterion 1-i, piece 1-i-a (story W5-8, split E7): every consumer call shape, member use and
//! implied bound of the buffered and failure surface: `ConsumerOutcome`, `ConsumerFailure`,
//! `ConsumerError`, `consume_json_response`, `consume_json_failure` and `consume_proto_failure`.
//! The read and terminal surface (1-i-b) is listed in `PENDING_1_I_B` until it is mirrored.
//!
//! Each block cites the grax-cli or grax-server line it mirrors, with `elapsed`, URLs and other
//! consumer-local types dropped. A missing member, field, variant, derive or signature is a compile
//! error here, before the consumers themselves can build (carry-forward 9). Behaviour is proven by
//! the `consumer_*` binaries; the assertions here only keep each shape exercised.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use grax_core::ErrorCode;
use grax_wire::proto;
use grax_wire::{
    to_json, WireCell, WireErrorCode, WireErrorResponse, WireExecutionMode, WireIndexJobState,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireResponse, WireResponseBody, WireStats,
    WireVersion, WIRE_VERSION,
};
use prost::bytes::Bytes;
use prost::Message;
use syn::visit::{self, Visit};

fn public(code: WireErrorCode) -> String {
    ErrorCode::from(code).public_message().to_string()
}

fn plan(profiled: bool) -> WirePlanDocument {
    WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 0,
            name: "NodeScan".to_string(),
            args: Vec::new(),
            children: Vec::new(),
            profile: profiled.then(|| WirePlanProfile {
                rows: 1,
                work: 1,
                time_coarse: "1".to_string(),
            }),
        }],
    }
}

fn response(body: WireResponseBody) -> WireResponse {
    WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body,
    }
}

fn rows_body(rows_returned: u64) -> WireResponseBody {
    WireResponseBody::Rows {
        columns: vec!["n".to_string()],
        rows: vec![vec![WireCell::Int(1)]],
        stats: WireStats { rows_returned },
    }
}

fn json<T: serde::Serialize>(value: &T) -> Vec<u8> {
    to_json(value).expect("encode").into_bytes()
}

/// `grpc.rs:197-214`: the `tonic::Status` details payload of `status_for` (as the W4 mirror).
fn status_details(code: ErrorCode, partial_plan: Option<&WirePlanDocument>) -> Bytes {
    let detail = proto::ErrorDetail {
        format_version: WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(code))),
        message: code.public_message().to_owned(),
        partial_plan: partial_plan
            .and_then(|plan| proto::wire_plan_document_to_proto_checked(plan).ok()),
    };
    Bytes::from(proto::encode_error_detail(&detail))
}

// ---- grax-cli, success admission (remote_backend.rs) ----------------------------------------

/// The request facts `run_statement` derives before classifying (`remote_backend.rs:1380-1450`).
struct Admission {
    mode: WireExecutionMode,
    explain_admitted: bool,
    profile_read: bool,
    profile_write: bool,
    profile_ddl: bool,
}

impl Admission {
    fn plain(mode: WireExecutionMode) -> Self {
        Admission {
            mode,
            explain_admitted: false,
            profile_read: false,
            profile_write: false,
            profile_ddl: false,
        }
    }
}

/// `presentation.rs:434-439` (no derive, as in the source).
struct DdlPresentation {
    job_id: u32,
    index_id: u32,
    generation: u32,
    state: WireIndexJobState,
}

/// `remote_backend.rs:1125` (no derive, as in the source).
enum DecodedOutcome {
    Rows((Vec<String>, Vec<Vec<WireCell>>)),
    Ddl(DdlPresentation),
    Committed,
    Plan((WirePlanDocument, &'static str)),
}

/// `remote_backend.rs:1174-1178`.
fn plan_is_unprofiled(plan: &WirePlanDocument) -> bool {
    plan.segments
        .first()
        .is_none_or(|segment| segment.profile.is_none())
}

/// `remote_backend.rs:1702-1708`.
fn execution_mode_word(mode: WireExecutionMode) -> &'static str {
    match mode {
        WireExecutionMode::Auto => "auto",
        WireExecutionMode::Read => "read",
        WireExecutionMode::Write => "write",
    }
}

/// `remote_backend.rs:1650-1656`.
fn consumer_outcome_kind(outcome: &grax_wire::ConsumerOutcome) -> &'static str {
    match outcome {
        grax_wire::ConsumerOutcome::Rows { .. } => "rows",
        grax_wire::ConsumerOutcome::Write { .. } => "write",
        grax_wire::ConsumerOutcome::Ddl { .. } => "ddl",
        grax_wire::ConsumerOutcome::Plan { .. } => "plan",
        grax_wire::ConsumerOutcome::Committed => "committed",
    }
}

/// `remote_backend.rs:1451-1548`: the `Success(outcome)` arms.
fn admit(outcome: grax_wire::ConsumerOutcome, a: &Admission) -> Result<DecodedOutcome, String> {
    match outcome {
        grax_wire::ConsumerOutcome::Rows { columns, rows, .. }
            if a.mode == WireExecutionMode::Read && !(a.explain_admitted || a.profile_read) =>
        {
            Ok(DecodedOutcome::Rows((columns, rows)))
        }
        grax_wire::ConsumerOutcome::Write { columns, rows, .. }
            if a.mode == WireExecutionMode::Write && !(a.profile_write || a.profile_ddl) =>
        {
            Ok(DecodedOutcome::Rows((columns, rows)))
        }
        grax_wire::ConsumerOutcome::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } if a.mode == WireExecutionMode::Write && !(a.profile_write || a.profile_ddl) => {
            Ok(DecodedOutcome::Ddl(DdlPresentation {
                job_id,
                index_id,
                generation,
                state,
            }))
        }
        grax_wire::ConsumerOutcome::Committed
            if a.mode == WireExecutionMode::Write && !a.profile_ddl =>
        {
            Ok(DecodedOutcome::Committed)
        }
        grax_wire::ConsumerOutcome::Plan { plan } if a.explain_admitted => {
            if plan_is_unprofiled(&plan) {
                Ok(DecodedOutcome::Plan((plan, "planning")))
            } else {
                Err("a profiled plan for an EXPLAIN request".to_string())
            }
        }
        grax_wire::ConsumerOutcome::Plan { plan } if a.profile_read || a.profile_write => {
            if plan_is_unprofiled(&plan) {
                Err("an unprofiled plan for a PROFILE request".to_string())
            } else {
                Ok(DecodedOutcome::Plan((plan, "profile")))
            }
        }
        other => Err(format!(
            "a {} result for a {} request",
            consumer_outcome_kind(&other),
            execution_mode_word(a.mode)
        )),
    }
}

// ---- grax-cli, server failures (remote_backend.rs, application.rs) --------------------------

/// `application.rs:247-262` (no derive, as in the source).
enum RemoteMutationFailure {
    DefinitiveServer(grax_wire::ConsumerFailure, Duration),
}

enum FailureRoute {
    Mutation(RemoteMutationFailure),
    PartialProfile {
        message: String,
        partial_plan: WirePlanDocument,
    },
    Remote(String),
}

/// `remote_backend.rs:1560-1600`: the `ServerFailure(failure)` arm.
fn route_failure(failure: grax_wire::ConsumerFailure, a: &Admission) -> FailureRoute {
    let genuine_partial_plan = failure
        .partial_plan
        .as_ref()
        .filter(|plan| (a.profile_read || a.profile_write) && !plan_is_unprofiled(plan));
    if a.mode == WireExecutionMode::Write {
        let carried = if genuine_partial_plan.is_some() {
            failure
        } else {
            grax_wire::ConsumerFailure {
                partial_plan: None,
                ..failure
            }
        };
        FailureRoute::Mutation(RemoteMutationFailure::DefinitiveServer(
            carried,
            Duration::ZERO,
        ))
    } else if let Some(plan) = genuine_partial_plan.cloned() {
        FailureRoute::PartialProfile {
            message: format!("failed: {} ({:?})", failure.message, failure.code),
            partial_plan: plan,
        }
    } else {
        FailureRoute::Remote(format!("failed: {} ({:?})", failure.message, failure.code))
    }
}

/// `remote_backend.rs:1780-1798`, without the `TerminalReason`, `StatusBodyMismatch` and
/// `Redirect` variants (the terminal half is 1-i-b's).
#[derive(Debug, PartialEq)]
enum ResponseClassification {
    Success(grax_wire::ConsumerOutcome),
    ServerFailure(grax_wire::ConsumerFailure),
    Malformed(String),
}

/// `remote_backend.rs:1833-1838` and `:1855-1861`: the buffered arms of `classify_response`; every
/// fallback is reduced to `Malformed`.
fn classify_buffered(status: u16, body: &[u8]) -> ResponseClassification {
    if (200..300).contains(&status) {
        match grax_wire::decode_response(body) {
            Ok(response) => match grax_wire::consume_json_response(response) {
                Ok(outcome) => ResponseClassification::Success(outcome),
                Err(error) => ResponseClassification::Malformed(error.to_string()),
            },
            Err(error) => ResponseClassification::Malformed(error.to_string()),
        }
    } else {
        match grax_wire::decode_error_response(body) {
            Ok(response) => match grax_wire::consume_json_failure(response) {
                Ok(failure) => ResponseClassification::ServerFailure(failure),
                Err(error) => ResponseClassification::Malformed(error.to_string()),
            },
            Err(error) => ResponseClassification::Malformed(error.to_string()),
        }
    }
}

/// `remote_backend.rs:1913-1923`.
#[derive(Debug, PartialEq)]
enum AdminClassification<T> {
    Success(T),
    ServerFailure(grax_wire::ConsumerFailure),
    Malformed(String),
}

/// `remote_backend.rs:1925-1944`.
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
        match grax_wire::decode_error_response(body).map_err(|error| error.to_string()) {
            Ok(error_response) => match grax_wire::consume_json_failure(error_response) {
                Ok(failure) => AdminClassification::ServerFailure(failure),
                Err(error) => AdminClassification::Malformed(error.to_string()),
            },
            Err(decode_error) => AdminClassification::Malformed(decode_error),
        }
    }
}

#[test]
fn cli_success_admission_shapes() {
    // remote_backend.rs:5976-6007: the no-wildcard match and all five literals.
    fn label_for(outcome: &grax_wire::ConsumerOutcome) -> &'static str {
        match outcome {
            grax_wire::ConsumerOutcome::Rows { .. } => "Rows",
            grax_wire::ConsumerOutcome::Write { .. } => "Write",
            grax_wire::ConsumerOutcome::Ddl { .. } => "Ddl",
            grax_wire::ConsumerOutcome::Plan { .. } => "Plan",
            grax_wire::ConsumerOutcome::Committed => "Committed",
        }
    }
    let outcomes = [
        grax_wire::ConsumerOutcome::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            rows_returned: 1,
        },
        grax_wire::ConsumerOutcome::Write {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            rows_returned: 1,
        },
        grax_wire::ConsumerOutcome::Ddl {
            job_id: 1,
            index_id: 1,
            generation: 1,
            state: WireIndexJobState::Online,
        },
        grax_wire::ConsumerOutcome::Plan {
            plan: WirePlanDocument {
                segments: Vec::new(),
            },
        },
        grax_wire::ConsumerOutcome::Committed,
    ];
    assert_eq!(
        outcomes.iter().map(label_for).collect::<Vec<_>>(),
        ["Rows", "Write", "Ddl", "Plan", "Committed"]
    );

    // Each literal is what the JSON body folds to, and is admitted by its own request shape.
    let bodies = [
        rows_body(1),
        WireResponseBody::Write {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: WireStats { rows_returned: 1 },
        },
        WireResponseBody::Ddl {
            job_id: 1,
            index_id: 1,
            generation: 1,
            state: WireIndexJobState::Online,
        },
        WireResponseBody::Plan {
            plan: WirePlanDocument {
                segments: Vec::new(),
            },
        },
        WireResponseBody::Committed,
    ];
    let read = Admission::plain(WireExecutionMode::Read);
    let write = Admission::plain(WireExecutionMode::Write);
    let explain = Admission {
        explain_admitted: true,
        ..Admission::plain(WireExecutionMode::Read)
    };
    let admissions = [&read, &write, &write, &explain, &write];
    for ((body, expected), a) in bodies.into_iter().zip(&outcomes).zip(admissions) {
        let bytes = json(&response(body));
        let decoded = grax_wire::decode_response(&bytes).expect("decode");
        let outcome = grax_wire::consume_json_response(decoded).expect("fold");
        assert_eq!(&outcome, expected);
        assert!(admit(outcome, a).is_ok(), "{}", label_for(expected));
    }
    let Ok(DecodedOutcome::Rows((columns, rows))) = admit(outcomes[1].clone(), &write) else {
        panic!("a write's own rows");
    };
    assert_eq!(
        (columns, rows),
        (vec!["n".to_string()], vec![vec![WireCell::Int(1)]])
    );
    let Ok(DecodedOutcome::Ddl(DdlPresentation {
        job_id,
        index_id,
        generation,
        state,
    })) = admit(outcomes[2].clone(), &write)
    else {
        panic!("a DDL registration");
    };
    assert_eq!(
        (job_id, index_id, generation, state),
        (1, 1, 1, WireIndexJobState::Online)
    );
    assert_eq!(
        admit(outcomes[0].clone(), &explain).err(),
        Some("a rows result for a read request".to_string())
    );
    let profiled = grax_wire::ConsumerOutcome::Plan { plan: plan(true) };
    assert!(admit(profiled.clone(), &explain).is_err());
    let profile_read = Admission {
        profile_read: true,
        ..Admission::plain(WireExecutionMode::Read)
    };
    assert!(matches!(
        admit(profiled, &profile_read),
        Ok(DecodedOutcome::Plan((_, "profile")))
    ));
    let profile_ddl = Admission {
        profile_ddl: true,
        ..Admission::plain(WireExecutionMode::Write)
    };
    assert!(admit(grax_wire::ConsumerOutcome::Committed, &profile_ddl).is_err());
}

#[test]
fn cli_server_failure_shapes() {
    // application.rs:3524-3550: a full literal, then `..x.clone()`.
    let server_failure = grax_wire::ConsumerFailure {
        code: WireErrorCode::Busy,
        message: ErrorCode::from(WireErrorCode::Busy)
            .public_message()
            .to_string(),
        partial_plan: None,
    };
    let server_failure_with_plan = grax_wire::ConsumerFailure {
        partial_plan: Some(plan(true)),
        ..server_failure.clone()
    };

    // A write strips a plan that is not a genuine partial profile.
    let write = Admission::plain(WireExecutionMode::Write);
    let FailureRoute::Mutation(RemoteMutationFailure::DefinitiveServer(carried, elapsed)) =
        route_failure(server_failure_with_plan.clone(), &write)
    else {
        panic!("a write failure is a definitive mutation failure");
    };
    assert_eq!((carried, elapsed), (server_failure.clone(), Duration::ZERO));

    // A PROFILE read keeps a genuine partial profile; a plain read reports the code.
    let profile_read = Admission {
        profile_read: true,
        ..Admission::plain(WireExecutionMode::Read)
    };
    let FailureRoute::PartialProfile {
        message,
        partial_plan,
    } = route_failure(server_failure_with_plan, &profile_read)
    else {
        panic!("a genuine partial profile");
    };
    assert_eq!(partial_plan, plan(true));
    assert!(message.ends_with("(Busy)"), "{message}");
    let FailureRoute::Remote(text) =
        route_failure(server_failure, &Admission::plain(WireExecutionMode::Read))
    else {
        panic!("a plain remote failure");
    };
    assert!(text.contains(&public(WireErrorCode::Busy)), "{text}");
}

#[test]
fn cli_buffered_classification_shapes() {
    // remote_backend.rs:4040-4200, the buffered rows of the classification table.
    let well_formed_failure = WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code: WireErrorCode::InvalidQuery,
        message: public(WireErrorCode::InvalidQuery),
        partial_plan: None,
    };
    let mismatched_message_failure = WireErrorResponse {
        message: "not the canonical public message".to_string(),
        ..well_formed_failure.clone()
    };
    let consumer_shape_failure_body = response(rows_body(5));

    let success = classify_buffered(200, &json(&response(rows_body(1))));
    assert!(matches!(
        success,
        ResponseClassification::Success(grax_wire::ConsumerOutcome::Rows { .. })
    ));
    let failure = classify_buffered(500, &json(&well_formed_failure));
    assert!(matches!(
        failure,
        ResponseClassification::ServerFailure(ref f) if f.code == WireErrorCode::InvalidQuery
    ));
    assert!(matches!(
        classify_buffered(500, &json(&mismatched_message_failure)),
        ResponseClassification::Malformed(_)
    ));
    assert!(matches!(
        classify_buffered(200, &json(&consumer_shape_failure_body)),
        ResponseClassification::Malformed(_)
    ));

    // remote_backend.rs:4077: the consumer-invalid body is `RowCountMismatch`, and its text is
    // what `Malformed` carries.
    let expected = Err(grax_wire::ConsumerError::RowCountMismatch {
        declared: 5,
        actual: 1,
    });
    let folded = grax_wire::consume_json_response(consumer_shape_failure_body.clone());
    assert_eq!(folded, expected);
    let error = folded.expect_err("a row-count mismatch");
    assert_eq!(
        classify_buffered(200, &json(&consumer_shape_failure_body)),
        ResponseClassification::Malformed(error.to_string())
    );

    // remote_backend.rs:1925-1944, with the decoder passed as a fn item (`:2197`, `:2212`, `:2227`).
    assert!(matches!(
        classify_admin_response(500, &json(&well_formed_failure), grax_wire::decode_schema_response),
        AdminClassification::ServerFailure(ref f) if f.code == WireErrorCode::InvalidQuery
    ));
    assert!(matches!(
        classify_admin_response(
            500,
            &json(&mismatched_message_failure),
            grax_wire::decode_schema_response
        ),
        AdminClassification::Malformed(_)
    ));
    assert!(matches!(
        classify_admin_response(200, b"{}", grax_wire::decode_schema_response),
        AdminClassification::Malformed(_)
    ));
}

// ---- grax-server tests (http.rs, grpc.rs, phase6_gate.rs) -----------------------------------

/// `http.rs:1730-1737`, reduced to its wire fields.
#[derive(Debug)]
struct GrpcCancelFailure {
    detail_version: u32,
    failure: grax_wire::ConsumerFailure,
}

/// `http.rs:1771-1780` and `:1825-1834`.
fn grpc_cancel_failure(details: Bytes) -> GrpcCancelFailure {
    let detail = proto::ErrorDetail::decode(details).expect("decode gRPC error detail");
    GrpcCancelFailure {
        detail_version: detail.format_version,
        failure: grax_wire::consume_proto_failure(&detail).expect("consume gRPC error detail"),
    }
}

/// `phase6_gate.rs:3346-3363`.
fn consume_rows(rows: Vec<Vec<WireCell>>, label: &str) -> (Vec<String>, Vec<Vec<WireCell>>) {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["a".to_string(), "b".to_string()],
            stats: WireStats {
                rows_returned: rows.len() as u64,
            },
            rows,
        },
    };
    match grax_wire::consume_json_response(response) {
        Ok(grax_wire::ConsumerOutcome::Rows { columns, rows, .. }) => (columns, rows),
        other => {
            panic!("{label}: consume_json_response must decode a Rows outcome, got {other:?}")
        }
    }
}

/// `phase6_gate.rs:3911-3924`.
fn decode_json_block(block: &str, statement: &str) -> (Vec<String>, Vec<Vec<WireCell>>) {
    let response: WireResponse = grax_wire::from_json(block)
        .unwrap_or_else(|e| panic!("{statement}: the JSON response must decode, got {e:?}"));
    match grax_wire::consume_json_response(response) {
        Ok(grax_wire::ConsumerOutcome::Rows { columns, rows, .. }) => (columns, rows),
        other => {
            panic!("{statement}: consume_json_response must decode a Rows outcome, got {other:?}")
        }
    }
}

#[test]
fn server_failure_detail_shapes() {
    let cancel = grpc_cancel_failure(status_details(ErrorCode::InvalidArgument, None));
    assert_eq!(cancel.detail_version, WIRE_VERSION.0);
    assert_eq!(cancel.failure.code, WireErrorCode::InvalidArgument);
    assert!(format!("{cancel:?}").contains("InvalidArgument"));

    // grpc.rs:4700-4741: an over-deep plan is dropped, a bounded one is kept.
    let over_deep = WirePlanDocument {
        segments: vec![(0..grax_wire::MAX_NESTING_DEPTH + 1).fold(
            plan(false).segments.remove(0),
            |child, _| WirePlanNode {
                id: 0,
                name: "Inner".to_string(),
                args: Vec::new(),
                children: vec![child],
                profile: None,
            },
        )],
    };
    let dropped =
        proto::ErrorDetail::decode(status_details(ErrorCode::ResourceLimit, Some(&over_deep)))
            .expect("decode");
    assert!(dropped.partial_plan.is_none());
    let failure = grax_wire::consume_proto_failure(&dropped)
        .expect("a failure with the plan dropped is still decodable");
    assert_eq!(failure.code, WireErrorCode::ResourceLimit);
    assert_eq!(failure.message, ErrorCode::ResourceLimit.public_message());
    assert!(failure.partial_plan.is_none());
    let within = plan(true);
    let kept = proto::ErrorDetail::decode(status_details(ErrorCode::ResourceLimit, Some(&within)))
        .expect("decode");
    assert_eq!(
        grax_wire::consume_proto_failure(&kept)
            .expect("a bounded partial plan decodes")
            .partial_plan,
        Some(within)
    );
}

#[test]
fn phase6_gate_buffered_shapes() {
    let rows = vec![vec![WireCell::Int(1), WireCell::Str("x".to_string())]];
    let (columns, consumed) = consume_rows(rows.clone(), "recomposed");
    assert_eq!((columns.len(), consumed), (2, rows.clone()));
    let block = to_json(&WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: columns.clone(),
            rows: rows.clone(),
            stats: WireStats { rows_returned: 1 },
        },
    })
    .expect("encode");
    assert_eq!(decode_json_block(&block, "RETURN 1"), (columns, rows));
}

// ---- coverage guard ---------------------------------------------------------------------------

/// The 1-i-a items. Each must appear here in a value position (a call, a literal, a pattern or a
/// variant path), not only in an import, a signature or a macro body.
const ITEMS: [&str; 6] = [
    "consume_json_response",
    "consume_json_failure",
    "consume_proto_failure",
    "ConsumerOutcome",
    "ConsumerFailure",
    "ConsumerError",
];

/// The 1-i-b items, mirrored by p4c, which moves them into `ITEMS`.
const PENDING_1_I_B: [&str; 8] = [
    "consume_json_ndjson_read",
    "consume_proto_run",
    "consume_proto_terminal",
    "fold_terminal_envelope",
    "ConsumerTerminal",
    "TerminalFoldOutcome",
    "ReadOutcome",
    "ReadStreamViolation",
];

/// Every path segment in a value position. `use` trees and type positions are not visited, and
/// `syn` leaves macro bodies unparsed, so neither counts (W4-p8 F1).
#[derive(Default)]
struct ValueNames(BTreeSet<String>);

impl ValueNames {
    fn record(&mut self, path: &syn::Path) {
        self.0
            .extend(path.segments.iter().map(|s| s.ident.to_string()));
    }

    fn of(source: &str) -> BTreeSet<String> {
        let mut names = ValueNames::default();
        names.visit_file(&syn::parse_file(source).expect("parses"));
        names.0
    }
}

impl<'ast> Visit<'ast> for ValueNames {
    fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
        self.record(&node.path);
        visit::visit_expr_path(self, node);
    }

    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        self.record(&node.path);
        visit::visit_expr_struct(self, node);
    }

    fn visit_pat_struct(&mut self, node: &'ast syn::PatStruct) {
        self.record(&node.path);
        visit::visit_pat_struct(self, node);
    }

    fn visit_pat_tuple_struct(&mut self, node: &'ast syn::PatTupleStruct) {
        self.record(&node.path);
        visit::visit_pat_tuple_struct(self, node);
    }
}

fn read_crate_file(rel: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|_| panic!("read {rel}"))
}

#[test]
fn mirror_names_every_1_i_a_item_in_value_position() {
    let found = ValueNames::of(&read_crate_file("tests/consumer_contract_consumer.rs"));
    for name in ITEMS {
        assert!(found.contains(name), "{name} is not mirrored");
    }
}

#[test]
fn listed_items_are_exactly_the_consumer_re_exports() {
    // Under `consumer`, only plain names are understood; anything else would hide a re-export.
    fn names(tree: &syn::UseTree, under_consumer: bool, out: &mut BTreeSet<String>) {
        match tree {
            syn::UseTree::Path(path) if under_consumer => {
                panic!("nested path `{}` under consumer", path.ident)
            }
            syn::UseTree::Path(path) => names(&path.tree, path.ident == "consumer", out),
            syn::UseTree::Group(group) => {
                for tree in &group.items {
                    names(tree, under_consumer, out);
                }
            }
            syn::UseTree::Name(name) if under_consumer => {
                out.insert(name.ident.to_string());
            }
            syn::UseTree::Rename(rename) if under_consumer => {
                panic!("renamed re-export `{}` under consumer", rename.ident)
            }
            syn::UseTree::Glob(_) if under_consumer => panic!("glob re-export under consumer"),
            _ => {}
        }
    }
    let lib = syn::parse_file(&read_crate_file("src/lib.rs")).expect("parses");
    let mut exported = BTreeSet::new();
    for item in &lib.items {
        if let syn::Item::Use(item) = item {
            if matches!(item.vis, syn::Visibility::Public(_)) {
                names(&item.tree, false, &mut exported);
            }
        }
    }
    let listed: BTreeSet<String> = ITEMS
        .iter()
        .chain(&PENDING_1_I_B)
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(listed, exported);
}

#[test]
fn value_position_collector_self_test() {
    let found = ValueNames::of(
        "use grax_wire::Imported;\n\
         fn f(_: TypeOnly) -> Result<(), AlsoType> { assert!(InMacro(1)); Ok(()) }\n\
         fn g(o: Outcome) {\n\
             called(1);\n\
             let _ = Literal { a: 1 };\n\
             let Tuple(_) = o;\n\
             let _ = Enum::Unit;\n\
         }\n",
    );
    for absent in ["Imported", "TypeOnly", "AlsoType", "InMacro", "Outcome"] {
        assert!(!found.contains(absent), "{absent} must not count");
    }
    for present in ["called", "Literal", "Tuple", "Enum", "Unit"] {
        assert!(found.contains(present), "{present} must count");
    }
}
