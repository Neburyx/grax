//! The `FORBIDDEN_SPELLINGS` test. A client's own classification of a lost answer is not part of the
//! wire (ADR-037), so no consumer type, variant, `Debug`/`Display` text, encoded payload or
//! `grax-wire` source spells it in any case or separator style. The one exception is the name of the
//! error code a server sends for a commit it cannot vouch for, where it names that code.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use grax_core::{DatabaseId, EdgeId, ErrorCode, NodeId};
use grax_wire::proto::{self, row_batch::Body as Frame};
use grax_wire::{
    encode_ndjson_record, to_json, ConsumerError, ConsumerFailure, ConsumerOutcome,
    ConsumerTerminal, ReadOutcome, ReadStreamViolation, TerminalFoldOutcome, WireCell, WireEdge,
    WireEffectiveDeadline, WireError, WireErrorCode, WireErrorResponse, WireIndexJobState,
    WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireNode, WirePath, WirePlanArg,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle, WireResponse,
    WireResponseBody, WireStats, WireTerminalBody, WireTerminalEnvelope, WireTerminalReason,
    WireTerminalStats, WireVersion,
};
use prost::Message;
use syn::visit::{self, Visit};

// Two separate consts, joined only at run time: `squash` would join adjacent literals, so this
// file never spells the needle (`this_file_never_names_it`).
const HEAD: &str = "outcome";
const BARE_UNKNOWN: &str = "unknown";

/// The normalized needles; the bare-word check is separate and narrower (`says_unknown`).
fn forbidden_spellings() -> [String; 1] {
    [format!("{HEAD}{BARE_UNKNOWN}")]
}

/// Lowercased, with every non-alphanumeric character removed, so every case and separator style
/// of the two words normalizes to the needle.
fn squash(text: &str) -> String {
    text.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn names_it(text: &str) -> bool {
    let text = squash(text);
    forbidden_spellings()
        .iter()
        .any(|needle| text.contains(needle.as_str()))
}

fn says_unknown(text: &str) -> bool {
    text.to_lowercase().contains(BARE_UNKNOWN)
}

fn camel(word: &str) -> String {
    word[..1].to_uppercase() + &word[1..]
}

/// The source without the error code's variant: as a path through an error code type, or as the
/// line that declares or lists it.
fn without_the_code_variant(source: &str) -> String {
    let variant = camel(HEAD) + &camel(BARE_UNKNOWN);
    let declared = [format!("{variant},"), format!("{variant} = 42,")];
    let lines: Vec<&str> = source
        .lines()
        .filter(|line| !declared.iter().any(|own| line.trim() == own))
        .collect();
    lines
        .join("\n")
        .replace(&format!("ErrorCode::{variant}"), "ErrorCode::_")
}

/// The encoded failure without the error code's name as the value of a JSON string.
fn without_the_code_value(text: &str) -> String {
    let name = format!("{HEAD}_{BARE_UNKNOWN}").to_uppercase();
    text.replace(&format!("\"{name}\""), "\"\"")
}

fn assert_never_named(label: &str, text: &str) {
    assert!(
        !names_it(text),
        "{label} names the forbidden outcome: {text}"
    );
}

// ---- one value of every variant -------------------------------------------------------------------

/// The sample's variant indices must be exactly `0..count`; the exhaustive `index` match makes a
/// new variant a compile error here.
fn every_variant<T>(samples: &[T], index: fn(&T) -> usize, count: usize) {
    let indices: Vec<usize> = samples.iter().map(index).collect();
    assert_eq!(indices, (0..count).collect::<Vec<_>>());
}

fn plan() -> WirePlanDocument {
    WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 7,
            name: "NodeScan".to_owned(),
            args: vec![WirePlanArg {
                name: "label".to_owned(),
                value: "Person".to_owned(),
            }],
            children: vec![],
            profile: Some(WirePlanProfile {
                rows: 2,
                work: 3,
                time_coarse: "1500".to_owned(),
            }),
        }],
    }
}

/// Every cell shape; no name, key or text contains the bare word.
fn row() -> Vec<WireCell> {
    let props = BTreeMap::from([("name".to_owned(), WireCell::Str("Ada".to_owned()))]);
    vec![
        WireCell::Null,
        WireCell::Bool(true),
        WireCell::Int(i64::MAX),
        WireCell::Float(f64::NAN),
        WireCell::Float(-0.0),
        WireCell::Bytes(vec![0, 1, 0xff]),
        WireCell::List(vec![WireCell::Int(1)]),
        WireCell::Map(BTreeMap::from([("$graxk".to_owned(), WireCell::Null)])),
        WireCell::Node(WireNode {
            db: DatabaseId(1),
            id: NodeId(2),
            labels: vec!["Person".to_owned()],
            props: props.clone(),
        }),
        WireCell::Edge(WireEdge {
            db: DatabaseId(1),
            id: EdgeId(3),
            ty: "KNOWS".to_owned(),
            src: NodeId(2),
            dst: NodeId(4),
            props,
        }),
        WireCell::Path(WirePath {
            db: DatabaseId(1),
            nodes: vec![NodeId(2), NodeId(4)],
            edges: vec![EdgeId(3)],
        }),
    ]
}

fn columns() -> Vec<String> {
    (0..row().len()).map(|i| format!("c{i}")).collect()
}

fn outcomes() -> Vec<ConsumerOutcome> {
    let samples = vec![
        ConsumerOutcome::Rows {
            columns: columns(),
            rows: vec![row()],
            rows_returned: 1,
        },
        ConsumerOutcome::Write {
            columns: columns(),
            rows: vec![row()],
            rows_returned: 1,
        },
        ConsumerOutcome::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: WireIndexJobState::Building,
        },
        ConsumerOutcome::Plan { plan: plan() },
        ConsumerOutcome::Committed,
    ];
    every_variant(
        &samples,
        |o| match o {
            ConsumerOutcome::Rows { .. } => 0,
            ConsumerOutcome::Write { .. } => 1,
            ConsumerOutcome::Ddl { .. } => 2,
            ConsumerOutcome::Plan { .. } => 3,
            ConsumerOutcome::Committed => 4,
        },
        5,
    );
    samples
}

fn violations() -> Vec<ReadStreamViolation> {
    let samples = vec![
        ReadStreamViolation::MissingHeader,
        ReadStreamViolation::DuplicateHeader,
        ReadStreamViolation::MissingTerminal,
        ReadStreamViolation::TrailingRecords,
    ];
    every_variant(
        &samples,
        |v| match v {
            ReadStreamViolation::MissingHeader => 0,
            ReadStreamViolation::DuplicateHeader => 1,
            ReadStreamViolation::MissingTerminal => 2,
            ReadStreamViolation::TrailingRecords => 3,
        },
        4,
    );
    samples
}

fn wire_errors() -> Vec<WireError> {
    vec![
        WireError::UnresolvedName {
            kind: "label",
            id: 9,
        },
        WireError::Codec("trailing characters".to_owned()),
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
        WireError::InvalidQueryHandle,
        WireError::InvalidMetadata,
    ]
}

/// One of every variant, then `InvalidPayload` over every `WireError`.
fn errors() -> Vec<ConsumerError> {
    let mut samples = vec![
        ConsumerError::UnsupportedVersion,
        ConsumerError::InvalidPayload(WireError::InvalidEnvelope),
        ConsumerError::MalformedReadStream {
            reason: ReadStreamViolation::MissingHeader,
        },
        ConsumerError::RowCountMismatch {
            declared: 2,
            actual: 1,
        },
        ConsumerError::RowWidthMismatch {
            row: 0,
            expected: 2,
            actual: 1,
        },
        ConsumerError::MixedPlanProfiles,
        ConsumerError::NonCanonicalFailureMessage {
            code: WireErrorCode::Busy,
        },
        ConsumerError::UnexpectedRowBatch,
    ];
    every_variant(
        &samples,
        |e| match e {
            ConsumerError::UnsupportedVersion => 0,
            ConsumerError::InvalidPayload(_) => 1,
            ConsumerError::MalformedReadStream { .. } => 2,
            ConsumerError::RowCountMismatch { .. } => 3,
            ConsumerError::RowWidthMismatch { .. } => 4,
            ConsumerError::MixedPlanProfiles => 5,
            ConsumerError::NonCanonicalFailureMessage { .. } => 6,
            ConsumerError::UnexpectedRowBatch => 7,
        },
        8,
    );
    samples.extend(
        violations()
            .into_iter()
            .map(|reason| ConsumerError::MalformedReadStream { reason }),
    );
    samples.extend(wire_errors().into_iter().map(ConsumerError::InvalidPayload));
    samples
}

fn failure(partial_plan: Option<WirePlanDocument>) -> ConsumerFailure {
    ConsumerFailure {
        code: WireErrorCode::UnknownFunction,
        message: ErrorCode::UnknownFunction.public_message().to_owned(),
        partial_plan,
    }
}

fn terminals() -> Vec<ConsumerTerminal> {
    let samples = vec![
        ConsumerTerminal::Clean { rows_returned: 1 },
        ConsumerTerminal::Reason {
            reason: WireTerminalReason::CommitCritical,
            rows_returned: 0,
        },
    ];
    every_variant(
        &samples,
        |t| match t {
            ConsumerTerminal::Clean { .. } => 0,
            ConsumerTerminal::Reason { .. } => 1,
        },
        2,
    );
    samples
}

fn fold_outcomes() -> Vec<TerminalFoldOutcome> {
    let samples = vec![
        TerminalFoldOutcome::Terminal(ConsumerTerminal::Clean { rows_returned: 0 }),
        TerminalFoldOutcome::Failure(failure(None)),
    ];
    every_variant(
        &samples,
        |t| match t {
            TerminalFoldOutcome::Terminal(_) => 0,
            TerminalFoldOutcome::Failure(_) => 1,
        },
        2,
    );
    samples
}

fn handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes([0x11; 16])
}

fn deadline() -> Option<WireEffectiveDeadline> {
    Some(WireEffectiveDeadline {
        timeout_ms: 250,
        clamped: true,
    })
}

fn read_outcomes() -> Vec<ReadOutcome> {
    let samples = vec![
        ReadOutcome::Outcome {
            outcome: ConsumerOutcome::Committed,
            reason: Some(WireTerminalReason::Disconnect),
            handle: Some(handle()),
            effective_deadline: deadline(),
        },
        ReadOutcome::Failure {
            failure: failure(Some(plan())),
            handle: Some(handle()),
            effective_deadline: deadline(),
        },
    ];
    every_variant(
        &samples,
        |r| match r {
            ReadOutcome::Outcome { .. } => 0,
            ReadOutcome::Failure { .. } => 1,
        },
        2,
    );
    samples
}

#[test]
fn consumer_types_and_variants_never_name_it() {
    let type_names = [
        std::any::type_name::<ConsumerOutcome>(),
        std::any::type_name::<ReadStreamViolation>(),
        std::any::type_name::<ConsumerError>(),
        std::any::type_name::<ConsumerFailure>(),
        std::any::type_name::<ConsumerTerminal>(),
        std::any::type_name::<TerminalFoldOutcome>(),
        std::any::type_name::<ReadOutcome>(),
    ];
    for name in type_names {
        assert_never_named("a consumer type name", name);
    }

    let mut debug: Vec<String> = Vec::new();
    debug.extend(outcomes().iter().map(|v| format!("{v:?}")));
    debug.extend(violations().iter().map(|v| format!("{v:?}")));
    debug.extend(errors().iter().map(|v| format!("{v:?}")));
    debug.extend([failure(None), failure(Some(plan()))].map(|v| format!("{v:?}")));
    debug.extend(terminals().iter().map(|v| format!("{v:?}")));
    debug.extend(fold_outcomes().iter().map(|v| format!("{v:?}")));
    debug.extend(read_outcomes().iter().map(|v| format!("{v:?}")));
    for text in &debug {
        assert_never_named("a consumer Debug", text);
    }
    for error in errors() {
        assert_never_named("a ConsumerError Display", &error.to_string());
    }
}

struct Idents(Vec<String>);

impl<'ast> Visit<'ast> for Idents {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.0.push(ident.to_string());
        visit::visit_ident(self, ident);
    }
}

fn src_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src")
}

#[test]
fn consumer_source_idents_never_name_it() {
    let path = src_dir().join("consumer.rs");
    let source = std::fs::read_to_string(&path).expect("consumer.rs reads");
    let mut idents = Idents(Vec::new());
    idents.visit_file(&syn::parse_file(&source).expect("consumer.rs parses"));
    assert!(
        idents.0.iter().any(|i| i == "ConsumerOutcome"),
        "no idents seen"
    );
    for ident in &idents.0 {
        assert_never_named("a consumer.rs ident", ident);
    }
}

// ---- encoded text ---------------------------------------------------------------------------------

/// Every wire code, enumerated from the protobuf enum rather than a hand list.
fn all_wire_codes() -> Vec<WireErrorCode> {
    let codes: Vec<WireErrorCode> = (0..128)
        .filter_map(|i| proto::ErrorCode::try_from(i).ok())
        .filter_map(|code| proto::proto_error_code_to_wire(code).ok())
        .collect();
    let distinct: std::collections::BTreeSet<String> =
        codes.iter().map(|code| format!("{code:?}")).collect();
    assert_eq!((codes.len(), distinct.len()), (42, 42), "{codes:?}");
    codes
}

fn success_bodies() -> Vec<WireResponseBody> {
    let stats = WireStats { rows_returned: 1 };
    let mut bodies = vec![
        WireResponseBody::Rows {
            columns: columns(),
            rows: vec![row()],
            stats,
        },
        WireResponseBody::Write {
            columns: columns(),
            rows: vec![row()],
            stats,
        },
        WireResponseBody::Plan { plan: plan() },
        WireResponseBody::Committed,
    ];
    bodies.extend(
        [
            WireIndexJobState::Building,
            WireIndexJobState::Online,
            WireIndexJobState::Failed,
            WireIndexJobState::Cancelled,
            WireIndexJobState::Dropping,
            WireIndexJobState::Removed,
        ]
        .map(|state| WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state,
        }),
    );
    bodies
}

fn terminal(body: WireTerminalBody) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: Some(handle()),
        effective_deadline: deadline(),
        body,
    }
}

fn non_error_terminals() -> Vec<WireTerminalEnvelope> {
    let stats = WireTerminalStats { rows_returned: 1 };
    let mut terminals = vec![terminal(WireTerminalBody::Clean { stats })];
    terminals.extend(
        [
            WireTerminalReason::Deadline,
            WireTerminalReason::Cancelled,
            WireTerminalReason::Disconnect,
            WireTerminalReason::AdministrativeTermination,
            WireTerminalReason::CommitCritical,
        ]
        .map(|reason| terminal(WireTerminalBody::Reason { reason, stats })),
    );
    terminals
}

fn lossy(bytes: Vec<u8>) -> String {
    String::from_utf8_lossy(&bytes).into_owned()
}

fn frame(body: Frame) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WireVersion::CURRENT.0,
        handle: Some(proto::wire_query_handle_to_proto(&handle())),
        body: Some(body),
    }
}

/// The text of every success-side encoding: JSON bodies, non-error terminals, NDJSON header and row
/// records, and the matching protobuf frames.
fn success_side_texts() -> Vec<(String, String)> {
    let mut texts = Vec::new();
    for body in success_bodies() {
        let response = WireResponse {
            format_version: WireVersion::CURRENT,
            handle: Some(handle()),
            effective_deadline: deadline(),
            body: body.clone(),
        };
        texts.push((
            format!("JSON {body:?}"),
            to_json(&response).expect("encodes"),
        ));
        let batch = match &body {
            // A `Rows` body is never sent unary; its protobuf frames are covered below.
            WireResponseBody::Rows { .. } => continue,
            WireResponseBody::Committed => proto::wire_body_to_terminal_row_batch(&body),
            _ => proto::wire_body_to_terminal_row_batch_checked(&body).expect("checked"),
        };
        texts.push((format!("protobuf {body:?}"), lossy(batch.encode_to_vec())));
    }
    let records = [
        WireNdjsonRecord::Header(WireNdjsonHeader {
            format_version: WireVersion::CURRENT,
            columns: columns(),
        }),
        WireNdjsonRecord::Row(WireNdjsonRow { values: row() }),
    ];
    for record in records {
        let text = encode_ndjson_record(&record).expect("encodes");
        texts.push((format!("NDJSON {record:?}"), text));
    }
    let values = row()
        .iter()
        .map(|cell| proto::wire_cell_to_checked_value(cell).expect("checked"))
        .collect();
    let frames = [
        frame(Frame::Header(proto::RunHeader { columns: columns() })),
        frame(Frame::Rows(proto::Rows {
            rows: vec![proto::Row { values }],
        })),
    ];
    for batch in frames {
        texts.push((format!("protobuf {batch:?}"), lossy(batch.encode_to_vec())));
    }
    for envelope in non_error_terminals() {
        let json = to_json(&envelope).expect("encodes");
        let record = encode_ndjson_record(&WireNdjsonRecord::Terminal(envelope.clone()));
        let proto = proto::wire_terminal_envelope_to_proto(&envelope);
        texts.push((format!("JSON {envelope:?}"), json));
        texts.push((format!("NDJSON {envelope:?}"), record.expect("encodes")));
        texts.push((
            format!("protobuf {envelope:?}"),
            lossy(frame(Frame::Terminal(proto)).encode_to_vec()),
        ));
    }
    texts
}

/// Failures may spell the `UNKNOWN_FUNCTION` code, so only the needle applies to them.
fn failure_texts() -> Vec<(String, String)> {
    let mut texts = Vec::new();
    for code in all_wire_codes() {
        let message = ErrorCode::from(code).public_message().to_owned();
        let response = WireErrorResponse {
            format_version: WireVersion::CURRENT,
            code,
            message: message.clone(),
            partial_plan: Some(plan()),
        };
        texts.push((
            format!("JSON {code:?}"),
            to_json(&response).expect("encodes"),
        ));
        let detail = proto::ErrorDetail {
            format_version: WireVersion::CURRENT.0,
            code: i32::from(proto::wire_error_code_to_proto(code)),
            message: message.clone(),
            partial_plan: proto::wire_plan_document_to_proto_checked(&plan()).ok(),
        };
        texts.push((
            format!("ErrorDetail {code:?}"),
            lossy(proto::encode_error_detail(&detail)),
        ));
        let envelope = terminal(WireTerminalBody::Error { code, message });
        let record = encode_ndjson_record(&WireNdjsonRecord::Terminal(envelope.clone()));
        let proto = proto::wire_terminal_envelope_to_proto(&envelope);
        texts.push((
            format!("JSON terminal {code:?}"),
            to_json(&envelope).expect("encodes"),
        ));
        texts.push((
            format!("NDJSON terminal {code:?}"),
            record.expect("encodes"),
        ));
        texts.push((
            format!("protobuf terminal {code:?}"),
            lossy(frame(Frame::Terminal(proto)).encode_to_vec()),
        ));
    }
    texts
}

#[test]
fn encoded_success_and_failure_text_never_names_it() {
    for (label, text) in success_side_texts() {
        assert_never_named(&label, &text);
        assert!(
            !says_unknown(&text),
            "{label} encodes {BARE_UNKNOWN}: {text}"
        );
    }
    for (label, text) in failure_texts() {
        assert_never_named(&label, &without_the_code_value(&text));
    }
}

// ---- source scan ----------------------------------------------------------------------------------

fn rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("src reads") {
        let path = entry.expect("entry reads").path();
        if path.is_dir() {
            rs_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn grax_wire_sources_never_name_it() {
    let mut files = Vec::new();
    rs_files(&src_dir(), &mut files);
    assert!(
        files.len() >= 13 && files.iter().any(|f| f.ends_with("consumer.rs")),
        "the scan must read every grax-wire source, consumer.rs included: {files:?}"
    );
    for file in files {
        let text = std::fs::read_to_string(&file).expect("source reads");
        assert_never_named(
            &file.display().to_string(),
            &without_the_code_variant(&text),
        );
    }
}

#[test]
fn this_file_never_names_it() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/consumer_forbidden_spellings.rs"
    );
    let text = std::fs::read_to_string(path).expect("this file reads");
    assert!(
        text.contains("fn this_file_never_names_it"),
        "read the wrong file"
    );
    assert_never_named(path, &text);
}

#[test]
fn checker_reports_every_planted_spelling() {
    let (head, tail) = (HEAD, BARE_UNKNOWN);
    let planted = [
        camel(head) + &camel(tail),
        format!("{head}_{tail}"),
        format!("{head}_{tail}").to_uppercase(),
        format!("{head}-{tail}"),
        format!("{head} {tail}"),
    ];
    for spelling in planted {
        assert!(names_it(&format!("a {spelling}.")), "missed {spelling:?}");
    }
    assert!(!names_it("outcome: Committed; UNKNOWN_FUNCTION"));
    assert!(says_unknown(&BARE_UNKNOWN.to_uppercase()));
    assert!(!says_unknown("Committed"));

    // What is let through is the code's variant and value, and nothing shaped like them.
    let variant = camel(head) + &camel(tail);
    let value = format!("{head}_{tail}").to_uppercase();
    assert!(!names_it(&without_the_code_variant(&format!(
        "    {variant},\n    {variant} = 42,\n    WireErrorCode::{variant} => ErrorCode::{variant},"
    ))));
    assert!(!names_it(&without_the_code_value(&format!(
        "\"code\":\"{value}\""
    ))));
    for spelling in [
        format!("Consumer{variant}"),
        format!("ConsumerOutcome::{variant}"),
    ] {
        assert!(
            names_it(&without_the_code_variant(&spelling)),
            "let through {spelling:?}"
        );
    }
    assert!(names_it(&without_the_code_value(&format!("the {value}"))));
}
