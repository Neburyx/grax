//! Criterion 4a: `WireError::code` source table and the `WireErrorCode` spellings, checked against
//! the error-code table of `spec/wire-format.md`.
//!
//! Each table is an exhaustive `match` with no wildcard plus a list without a hard-coded count, so a
//! new `WireError` or `ErrorCode` variant fails to compile here until its arm is added.

use std::collections::BTreeSet;
use std::mem::discriminant;
use std::path::PathBuf;

use grax_core::ErrorCode;
use grax_wire::{WireError, WireErrorCode};

const SPEC_TABLE_HEADER: &str = "| Core `ErrorCode` | Wire `code` |";

/// Expected `WireError::code` per variant, with the source of each row.
fn expected_code(error: &WireError) -> ErrorCode {
    match error {
        // phase5_gate.rs:682; spec :294-307
        WireError::NestingTooDeep => ErrorCode::InvalidArgument,
        // phase5_gate.rs:697; spec :294-307
        WireError::ValueTooLarge => ErrorCode::InvalidArgument,
        // phase5_gate.rs:7213-7219, http.rs:3028-3033; name tier 3, claim dto.rs:685
        WireError::InvalidQueryHandle => ErrorCode::InvalidArgument,
        // Unpinned (owner item U-19): the request-shape code, reused by W3's capability metadata
        WireError::InvalidMetadata => ErrorCode::InvalidArgument,
        // phase5_gate.rs:711; spec :294-307
        WireError::ResponseBufferOverflow => ErrorCode::ResponseBufferOverflow,
        // phase5_gate.rs:620; spec :304
        WireError::UnsupportedVersion => ErrorCode::UnsupportedVersion,
        // phase5_gate.rs:3789,3814,7874; http.rs:821-826
        WireError::Codec(_) => ErrorCode::CodecError,
        // tier 3, claim error.rs:287
        WireError::UnsupportedValue => ErrorCode::UnsupportedStatement,
        // Unpinned (U-13) rows below.
        WireError::UnresolvedName { .. } => ErrorCode::InternalError,
        WireError::InvalidEntity => ErrorCode::InvalidArgument,
        WireError::InvalidTaggedInt => ErrorCode::InvalidArgument,
        WireError::InvalidEnvelope => ErrorCode::InvalidArgument,
        WireError::UnknownTag => ErrorCode::InvalidArgument,
        WireError::UnknownEnum => ErrorCode::InvalidArgument,
        WireError::NonCanonicalBase64 => ErrorCode::InvalidArgument,
        WireError::MapEscapeRequired => ErrorCode::InvalidArgument,
        WireError::DuplicateKey => ErrorCode::InvalidArgument,
    }
}

/// One value of every `WireError` variant; a variant added to `expected_code` gets a sample here.
fn wire_error_samples() -> Vec<WireError> {
    vec![
        WireError::UnresolvedName {
            kind: "label",
            id: 7,
        },
        WireError::Codec("boom".to_owned()),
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

/// The spec spelling of every core code.
fn spec_spelling(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::SyntaxError => "SYNTAX_ERROR",
        ErrorCode::UnsupportedStatement => "UNSUPPORTED_STATEMENT",
        ErrorCode::UnsupportedVersion => "UNSUPPORTED_VERSION",
        ErrorCode::ResourceLimit => "RESOURCE_LIMIT",
        ErrorCode::UndefinedVariable => "UNDEFINED_VARIABLE",
        ErrorCode::UnknownFunction => "UNKNOWN_FUNCTION",
        ErrorCode::InvalidQuery => "INVALID_QUERY",
        ErrorCode::UnknownParameter => "UNKNOWN_PARAMETER",
        ErrorCode::InvalidArgument => "INVALID_ARGUMENT",
        ErrorCode::TypeError => "TYPE_ERROR",
        ErrorCode::DdlRequiresAutoCommit => "DDL_REQUIRES_AUTO_COMMIT",
        ErrorCode::RequestTooLarge => "REQUEST_TOO_LARGE",
        ErrorCode::WriteTooLarge => "WRITE_TOO_LARGE",
        ErrorCode::ArithmeticOverflow => "ARITHMETIC_OVERFLOW",
        ErrorCode::CapacityError => "CAPACITY_ERROR",
        ErrorCode::Cancelled => "CANCELLED",
        ErrorCode::DeadlineExceeded => "DEADLINE_EXCEEDED",
        ErrorCode::Busy => "BUSY",
        ErrorCode::DatabaseBusy => "DATABASE_BUSY",
        ErrorCode::SchedulerAlreadyRunning => "SCHEDULER_ALREADY_RUNNING",
        ErrorCode::SchedulerPanicked => "SCHEDULER_PANICKED",
        ErrorCode::AlreadyServing => "ALREADY_SERVING",
        ErrorCode::InvalidConfiguration => "INVALID_CONFIGURATION",
        ErrorCode::UnsupportedFile => "UNSUPPORTED_FILE",
        ErrorCode::MigrationRequired => "MIGRATION_REQUIRED",
        ErrorCode::IoError => "IO_ERROR",
        ErrorCode::CodecError => "CODEC_ERROR",
        ErrorCode::Corruption => "CORRUPTION",
        ErrorCode::NodeNotFound => "NODE_NOT_FOUND",
        ErrorCode::EdgeNotFound => "EDGE_NOT_FOUND",
        ErrorCode::MissingEndpoint => "MISSING_ENDPOINT",
        ErrorCode::NodeHasEdges => "NODE_HAS_EDGES",
        ErrorCode::IndexEncodingError => "INDEX_ENCODING_ERROR",
        ErrorCode::IndexAlreadyExists => "INDEX_ALREADY_EXISTS",
        ErrorCode::IndexNotFound => "INDEX_NOT_FOUND",
        ErrorCode::IndexJobNotFound => "INDEX_JOB_NOT_FOUND",
        ErrorCode::InternalError => "INTERNAL_ERROR",
        ErrorCode::ResponseBufferOverflow => "RESPONSE_BUFFER_OVERFLOW",
        ErrorCode::SchedulerStopped => "SCHEDULER_STOPPED",
        ErrorCode::StorageUnavailable => "STORAGE_UNAVAILABLE",
        ErrorCode::NotPermitted => "NOT_PERMITTED",
        ErrorCode::OutcomeUnknown => "OUTCOME_UNKNOWN",
    }
}

/// Every core code, in spec table order; a code added to `spec_spelling` gets an entry here.
const CORE_CODES: &[ErrorCode] = &[
    ErrorCode::SyntaxError,
    ErrorCode::UnsupportedStatement,
    ErrorCode::UnsupportedVersion,
    ErrorCode::ResourceLimit,
    ErrorCode::UndefinedVariable,
    ErrorCode::UnknownFunction,
    ErrorCode::InvalidQuery,
    ErrorCode::UnknownParameter,
    ErrorCode::InvalidArgument,
    ErrorCode::TypeError,
    ErrorCode::DdlRequiresAutoCommit,
    ErrorCode::RequestTooLarge,
    ErrorCode::WriteTooLarge,
    ErrorCode::ArithmeticOverflow,
    ErrorCode::CapacityError,
    ErrorCode::Cancelled,
    ErrorCode::DeadlineExceeded,
    ErrorCode::Busy,
    ErrorCode::DatabaseBusy,
    ErrorCode::SchedulerAlreadyRunning,
    ErrorCode::SchedulerPanicked,
    ErrorCode::AlreadyServing,
    ErrorCode::InvalidConfiguration,
    ErrorCode::UnsupportedFile,
    ErrorCode::MigrationRequired,
    ErrorCode::IoError,
    ErrorCode::CodecError,
    ErrorCode::Corruption,
    ErrorCode::NodeNotFound,
    ErrorCode::EdgeNotFound,
    ErrorCode::MissingEndpoint,
    ErrorCode::NodeHasEdges,
    ErrorCode::IndexEncodingError,
    ErrorCode::IndexAlreadyExists,
    ErrorCode::IndexNotFound,
    ErrorCode::IndexJobNotFound,
    ErrorCode::InternalError,
    ErrorCode::ResponseBufferOverflow,
    ErrorCode::SchedulerStopped,
    ErrorCode::StorageUnavailable,
    ErrorCode::NotPermitted,
    ErrorCode::OutcomeUnknown,
];

/// The `(core name, wire spelling)` rows of the spec's error-code table, parsed at run time.
fn spec_rows() -> Vec<(String, String)> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/wire-format.md");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    let mut lines = text
        .lines()
        .skip_while(|line| line.trim() != SPEC_TABLE_HEADER);
    assert!(
        lines.next().is_some(),
        "the spec has no error-code table header"
    );
    let rows: Vec<(String, String)> = lines
        .skip(1) // the `|---|---|` separator
        .take_while(|line| line.trim_start().starts_with('|'))
        .map(|line| {
            let cells: Vec<String> = line
                .trim()
                .trim_matches('|')
                .split('|')
                .map(|cell| cell.trim().trim_matches('`').to_owned())
                .collect();
            assert_eq!(cells.len(), 2, "malformed spec row `{line}`");
            (cells[0].clone(), cells[1].clone())
        })
        .collect();
    assert!(!rows.is_empty(), "the spec's error-code table has no rows");
    rows
}

fn json_string(spelling: &str) -> String {
    format!("\"{spelling}\"")
}

#[test]
fn wire_error_code_matches_the_source_table() {
    let samples = wire_error_samples();
    let distinct: Vec<_> = samples.iter().map(discriminant).collect();
    for (i, d) in distinct.iter().enumerate() {
        assert!(
            !distinct[..i].contains(d),
            "duplicate sample variant {:?}",
            samples[i]
        );
    }
    for sample in &samples {
        assert_eq!(sample.code(), expected_code(sample), "{sample:?}");
    }
}

#[test]
fn pinned_wire_error_codes() {
    assert_eq!(WireError::NestingTooDeep.code(), ErrorCode::InvalidArgument);
    assert_eq!(WireError::ValueTooLarge.code(), ErrorCode::InvalidArgument);
    assert_eq!(
        WireError::ResponseBufferOverflow.code(),
        ErrorCode::ResponseBufferOverflow
    );
    assert_eq!(
        WireError::UnsupportedVersion.code(),
        ErrorCode::UnsupportedVersion
    );
    assert_eq!(
        WireError::Codec("bad json".to_owned()).code(),
        ErrorCode::CodecError
    );
    assert_eq!(
        WireError::UnsupportedValue.code(),
        ErrorCode::UnsupportedStatement
    );
}

#[test]
fn wire_error_is_a_displayable_std_error() {
    for sample in wire_error_samples() {
        let error: &dyn std::error::Error = &sample;
        assert!(!error.to_string().is_empty(), "{sample:?}");
    }
    let unresolved = WireError::UnresolvedName {
        kind: "label",
        id: 7,
    }
    .to_string();
    assert!(
        unresolved.contains("label") && unresolved.contains('7'),
        "{unresolved}"
    );
    assert!(WireError::Codec("boom".to_owned())
        .to_string()
        .contains("boom"));
}

#[test]
fn core_code_list_is_complete_and_matches_the_spec_table() {
    let unique: BTreeSet<String> = CORE_CODES.iter().map(|c| format!("{c:?}")).collect();
    assert_eq!(unique.len(), CORE_CODES.len(), "CORE_CODES has duplicates");

    let rows = spec_rows();
    let names: BTreeSet<&str> = rows.iter().map(|(name, _)| name.as_str()).collect();
    let spellings: BTreeSet<&str> = rows.iter().map(|(_, spelling)| spelling.as_str()).collect();
    assert_eq!(names.len(), rows.len(), "duplicate core name in the spec");
    assert_eq!(
        spellings.len(),
        rows.len(),
        "duplicate spelling in the spec"
    );

    let expected: Vec<(String, String)> = CORE_CODES
        .iter()
        .map(|&c| (format!("{c:?}"), spec_spelling(c).to_owned()))
        .collect();
    assert_eq!(rows, expected);
}

#[test]
fn core_to_wire_to_core_round_trips_with_spec_spellings() {
    for &core in CORE_CODES {
        let wire = WireErrorCode::from(core);
        assert_eq!(ErrorCode::from(wire), core);
        assert_eq!(
            serde_json::to_string(&wire).expect("encode WireErrorCode"),
            json_string(spec_spelling(core)),
            "{core:?}"
        );
    }
}

#[test]
fn wire_spellings_decode_and_round_trip() {
    let rows = spec_rows();
    let mut decoded = BTreeSet::new();
    for (_, spelling) in &rows {
        let wire: WireErrorCode = serde_json::from_str(&json_string(spelling))
            .unwrap_or_else(|e| panic!("`{spelling}` does not decode: {e}"));
        assert_eq!(WireErrorCode::from(ErrorCode::from(wire)), wire);
        assert_eq!(
            serde_json::to_string(&wire).expect("encode WireErrorCode"),
            json_string(spelling)
        );
        decoded.insert(format!("{wire:?}"));
    }
    assert_eq!(
        decoded.len(),
        rows.len(),
        "two spellings decode to one code"
    );
}

#[test]
fn unknown_wire_spellings_are_rejected() {
    for json in [
        json_string("NOT_A_CODE"),
        json_string("syntax_error"),
        json_string("SyntaxError"),
        "7".to_owned(),
    ] {
        assert!(
            serde_json::from_str::<WireErrorCode>(&json).is_err(),
            "{json} decoded"
        );
    }
}
