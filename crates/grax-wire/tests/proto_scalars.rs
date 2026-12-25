//! The scalar, enum, handle and deadline conversions of `grax_wire::proto`. This file proves
//! exhaustiveness and the 42-code `ErrorCode` round trip only; the declaration-order proof of
//! `grax_core`'s `ErrorCode` lives in `proto_tags.rs`.

use std::collections::BTreeSet;
use std::path::PathBuf;

use grax_core::ErrorCode as CoreCode;
use grax_wire::proto::{self, ErrorCode, ExecutionMode, IndexJobState};
use grax_wire::{
    WireEffectiveDeadline, WireError, WireErrorCode, WireExecutionMode, WireIndexJobState,
    WireQueryHandle,
};

const CORE_CODES: [CoreCode; 42] = [
    CoreCode::SyntaxError,
    CoreCode::UnsupportedStatement,
    CoreCode::UnsupportedVersion,
    CoreCode::ResourceLimit,
    CoreCode::UndefinedVariable,
    CoreCode::UnknownFunction,
    CoreCode::InvalidQuery,
    CoreCode::UnknownParameter,
    CoreCode::InvalidArgument,
    CoreCode::TypeError,
    CoreCode::DdlRequiresAutoCommit,
    CoreCode::RequestTooLarge,
    CoreCode::WriteTooLarge,
    CoreCode::ArithmeticOverflow,
    CoreCode::CapacityError,
    CoreCode::Cancelled,
    CoreCode::DeadlineExceeded,
    CoreCode::Busy,
    CoreCode::DatabaseBusy,
    CoreCode::SchedulerAlreadyRunning,
    CoreCode::SchedulerPanicked,
    CoreCode::AlreadyServing,
    CoreCode::InvalidConfiguration,
    CoreCode::UnsupportedFile,
    CoreCode::MigrationRequired,
    CoreCode::IoError,
    CoreCode::CodecError,
    CoreCode::Corruption,
    CoreCode::NodeNotFound,
    CoreCode::EdgeNotFound,
    CoreCode::MissingEndpoint,
    CoreCode::NodeHasEdges,
    CoreCode::IndexEncodingError,
    CoreCode::IndexAlreadyExists,
    CoreCode::IndexNotFound,
    CoreCode::IndexJobNotFound,
    CoreCode::InternalError,
    CoreCode::ResponseBufferOverflow,
    CoreCode::SchedulerStopped,
    CoreCode::StorageUnavailable,
    CoreCode::NotPermitted,
    CoreCode::OutcomeUnknown,
];

/// `HANDLE` is `WireQueryHandle::from_bytes([0, 1, …, 15])`.
const HANDLE: &str = "AAECAwQFBgcICQoLDA0ODw";

#[test]
fn error_codes_round_trip_all_42() {
    let mut values = BTreeSet::new();
    for core in CORE_CODES {
        let wire = WireErrorCode::from(core);
        // grpc.rs:206: the detail carries `i32::from(wire_error_code_to_proto(..))`.
        let raw = i32::from(proto::wire_error_code_to_proto(wire));
        values.insert(raw);
        // src/phase5_gate.rs:266-270: decode side.
        let decoded = ErrorCode::try_from(raw).expect("known error code");
        assert_eq!(
            proto::proto_error_code_to_wire(decoded),
            Ok(wire),
            "{core:?}"
        );
    }
    assert_eq!(values, (1..=42).collect::<BTreeSet<i32>>());
}

#[test]
fn error_code_unspecified_and_unknown_are_rejected() {
    assert_eq!(
        proto::proto_error_code_to_wire(ErrorCode::Unspecified),
        Err(WireError::UnknownEnum)
    );
    assert_eq!(ErrorCode::try_from(0), Ok(ErrorCode::Unspecified));
    for raw in [43, -1, i32::MIN, i32::MAX] {
        assert!(ErrorCode::try_from(raw).is_err(), "{raw}");
    }
}

/// The arms of the `match` in `src/proto.rs`'s function `name`, as `(pattern, is a plain path)`.
fn match_arms(name: &str) -> Vec<(String, bool)> {
    struct Finder<'a> {
        name: &'a str,
        arms: Option<Vec<(String, bool)>>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
            if item.sig.ident == self.name {
                syn::visit::visit_item_fn(self, item);
            }
        }
        fn visit_expr_match(&mut self, expr: &'ast syn::ExprMatch) {
            assert!(self.arms.is_none(), "{} has one match", self.name);
            self.arms = Some(
                expr.arms
                    .iter()
                    .map(|arm| {
                        let path = match &arm.pat {
                            syn::Pat::Path(path) => Some(&path.path),
                            _ => None,
                        };
                        let text = path.map_or_else(
                            || "<non-path pattern>".to_owned(),
                            |path| {
                                path.segments
                                    .iter()
                                    .map(|s| s.ident.to_string())
                                    .collect::<Vec<_>>()
                                    .join("::")
                            },
                        );
                        // A path with two segments is an enum variant; one segment could bind.
                        let plain = arm.guard.is_none()
                            && path.is_some_and(|path| path.segments.len() == 2);
                        (text, plain)
                    })
                    .collect(),
            );
        }
    }
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/proto.rs");
    let text = std::fs::read_to_string(&path).expect("read src/proto.rs");
    let file = syn::parse_file(&text).expect("src/proto.rs parses");
    let mut finder = Finder { name, arms: None };
    syn::visit::Visit::visit_file(&mut finder, &file);
    finder
        .arms
        .unwrap_or_else(|| panic!("no match in `{name}`"))
}

#[test]
fn error_code_matches_are_wildcard_free() {
    for (name, scrutinee, arms) in [
        ("wire_error_code_to_proto", "WireErrorCode", 42),
        ("proto_error_code_to_wire", "ErrorCode", 43),
        // W4 holistic N1: the other two scalar enum helpers in `src/proto.rs`.
        ("proto_execution_mode", "ExecutionMode", 4),
        ("proto_job_state_to_wire", "IndexJobState", 7),
    ] {
        let found = match_arms(name);
        assert_eq!(found.len(), arms, "{name}: arm count");
        let mut variants = BTreeSet::new();
        for (pattern, plain) in &found {
            assert!(*plain, "{name}: `{pattern}` is not a plain variant path");
            assert!(
                pattern.starts_with(&format!("{scrutinee}::")),
                "{name}: {pattern}"
            );
            variants.insert(pattern.clone());
        }
        assert_eq!(variants.len(), arms, "{name}: every arm is distinct");
    }
}

#[test]
fn execution_mode_rejects_zero_and_unknown() {
    let accepted = [
        (ExecutionMode::Auto, WireExecutionMode::Auto),
        (ExecutionMode::Read, WireExecutionMode::Read),
        (ExecutionMode::Write, WireExecutionMode::Write),
    ];
    for (mode, wire) in accepted {
        // grpc.rs:375: the raw `RunRequest.mode`.
        assert_eq!(proto::proto_execution_mode(mode as i32), Ok(wire));
    }
    for raw in [ExecutionMode::Unspecified as i32, 4, -1, i32::MIN, i32::MAX] {
        assert_eq!(
            proto::proto_execution_mode(raw),
            Err(WireError::UnknownEnum),
            "{raw}"
        );
    }
}

#[test]
fn job_states_map_and_unspecified_is_rejected() {
    let states = [
        (IndexJobState::Building, WireIndexJobState::Building),
        (IndexJobState::Online, WireIndexJobState::Online),
        (IndexJobState::Failed, WireIndexJobState::Failed),
        (IndexJobState::Cancelled, WireIndexJobState::Cancelled),
        (IndexJobState::Dropping, WireIndexJobState::Dropping),
        (IndexJobState::Removed, WireIndexJobState::Removed),
    ];
    for (state, wire) in states {
        // tests/phase5_gate.rs:5989-5994: `try_from(ddl.state)` first.
        let decoded = IndexJobState::try_from(state as i32).expect("known job state");
        assert_eq!(proto::proto_job_state_to_wire(decoded), Ok(wire));
    }
    assert_eq!(
        proto::proto_job_state_to_wire(IndexJobState::Unspecified),
        Err(WireError::UnknownEnum)
    );
    assert!(IndexJobState::try_from(7).is_err());
}

#[test]
fn query_handles_round_trip_and_reject_non_canonical() {
    let handle = WireQueryHandle::from_bytes(std::array::from_fn(|i| i as u8));
    assert_eq!(handle.as_str(), HANDLE);
    let encoded = proto::wire_query_handle_to_proto(&handle);
    assert_eq!(encoded.value, HANDLE);
    assert_eq!(proto::proto_query_handle_to_wire(&encoded), Ok(handle));

    // The string rows of W2's rejection table (`tests/request_decode.rs:155-176`).
    let a20 = "A".repeat(20);
    let a21 = "A".repeat(21);
    for value in [
        String::new(),
        a21.clone(),
        format!("{a21}AA"),
        "S3A_B_ADMISSION_SENTINEL".to_owned(),
        format!("{a20}+A"),
        format!("{a20}/A"),
        format!("{a21}="),
        format!("{HANDLE}=="),
        format!("{a21}B"),
        format!("{a20}é"),
    ] {
        assert_eq!(
            proto::proto_query_handle_to_wire(&proto::QueryHandle {
                value: value.clone()
            }),
            Err(WireError::InvalidQueryHandle),
            "{value:?}"
        );
    }
}

#[test]
fn effective_deadlines_round_trip_at_the_extremes() {
    for timeout_ms in [0, 1, u64::MAX] {
        for clamped in [false, true] {
            let wire = WireEffectiveDeadline {
                timeout_ms,
                clamped,
            };
            // grpc.rs:407-409: used as `.map(fn)` over `Option<&_>`.
            let held: Option<&WireEffectiveDeadline> = Some(&wire);
            let encoded = held
                .map(proto::wire_effective_deadline_to_proto)
                .expect("some");
            assert_eq!(
                encoded,
                proto::EffectiveDeadline {
                    timeout_ms,
                    clamped
                }
            );
            assert_eq!(proto::proto_effective_deadline_to_wire(&encoded), wire);
        }
    }
}
