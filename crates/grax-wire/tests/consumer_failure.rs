//! W5 criterion 2b: `consume_json_failure` and `consume_proto_failure` fold every canonical failure
//! to the same `ConsumerFailure`, and reject the same faults, each encoding in a fixed precedence.

use grax_wire::WIRE_VERSION;
use std::time::Duration;

use grax_core::{
    ErrorCode, PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile,
    StatementFailure,
};
use grax_wire::proto;
use grax_wire::{
    consume_json_failure, consume_proto_failure, convert_failure, decode_error_response, to_json,
    ConsumerError, ConsumerFailure, WireError, WireErrorCode, WireErrorResponse, WirePlanArg,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireVersion, MAX_NESTING_DEPTH,
};
use prost::Message;

/// `plan.rs` `NON_CANONICAL_TIME_COARSE` (crate-private).
const NON_CANONICAL: &str = "time_coarse is not a canonical u128 decimal string";

/// Every core code with its wire spelling, written out independently of the `From` impls.
const CODES: [(ErrorCode, WireErrorCode); 42] = [
    (ErrorCode::SyntaxError, WireErrorCode::SyntaxError),
    (
        ErrorCode::UnsupportedStatement,
        WireErrorCode::UnsupportedStatement,
    ),
    (
        ErrorCode::UnsupportedVersion,
        WireErrorCode::UnsupportedVersion,
    ),
    (ErrorCode::ResourceLimit, WireErrorCode::ResourceLimit),
    (
        ErrorCode::UndefinedVariable,
        WireErrorCode::UndefinedVariable,
    ),
    (ErrorCode::UnknownFunction, WireErrorCode::UnknownFunction),
    (ErrorCode::InvalidQuery, WireErrorCode::InvalidQuery),
    (ErrorCode::UnknownParameter, WireErrorCode::UnknownParameter),
    (ErrorCode::InvalidArgument, WireErrorCode::InvalidArgument),
    (ErrorCode::TypeError, WireErrorCode::TypeError),
    (
        ErrorCode::DdlRequiresAutoCommit,
        WireErrorCode::DdlRequiresAutoCommit,
    ),
    (ErrorCode::RequestTooLarge, WireErrorCode::RequestTooLarge),
    (ErrorCode::WriteTooLarge, WireErrorCode::WriteTooLarge),
    (
        ErrorCode::ArithmeticOverflow,
        WireErrorCode::ArithmeticOverflow,
    ),
    (ErrorCode::CapacityError, WireErrorCode::CapacityError),
    (ErrorCode::Cancelled, WireErrorCode::Cancelled),
    (ErrorCode::DeadlineExceeded, WireErrorCode::DeadlineExceeded),
    (ErrorCode::Busy, WireErrorCode::Busy),
    (ErrorCode::DatabaseBusy, WireErrorCode::DatabaseBusy),
    (
        ErrorCode::SchedulerAlreadyRunning,
        WireErrorCode::SchedulerAlreadyRunning,
    ),
    (
        ErrorCode::SchedulerPanicked,
        WireErrorCode::SchedulerPanicked,
    ),
    (ErrorCode::AlreadyServing, WireErrorCode::AlreadyServing),
    (
        ErrorCode::InvalidConfiguration,
        WireErrorCode::InvalidConfiguration,
    ),
    (ErrorCode::UnsupportedFile, WireErrorCode::UnsupportedFile),
    (
        ErrorCode::MigrationRequired,
        WireErrorCode::MigrationRequired,
    ),
    (ErrorCode::IoError, WireErrorCode::IoError),
    (ErrorCode::CodecError, WireErrorCode::CodecError),
    (ErrorCode::Corruption, WireErrorCode::Corruption),
    (ErrorCode::NodeNotFound, WireErrorCode::NodeNotFound),
    (ErrorCode::EdgeNotFound, WireErrorCode::EdgeNotFound),
    (ErrorCode::MissingEndpoint, WireErrorCode::MissingEndpoint),
    (ErrorCode::NodeHasEdges, WireErrorCode::NodeHasEdges),
    (
        ErrorCode::IndexEncodingError,
        WireErrorCode::IndexEncodingError,
    ),
    (
        ErrorCode::IndexAlreadyExists,
        WireErrorCode::IndexAlreadyExists,
    ),
    (ErrorCode::IndexNotFound, WireErrorCode::IndexNotFound),
    (ErrorCode::IndexJobNotFound, WireErrorCode::IndexJobNotFound),
    (ErrorCode::InternalError, WireErrorCode::InternalError),
    (
        ErrorCode::ResponseBufferOverflow,
        WireErrorCode::ResponseBufferOverflow,
    ),
    (ErrorCode::SchedulerStopped, WireErrorCode::SchedulerStopped),
    (
        ErrorCode::StorageUnavailable,
        WireErrorCode::StorageUnavailable,
    ),
    (ErrorCode::NotPermitted, WireErrorCode::NotPermitted),
    (ErrorCode::OutcomeUnknown, WireErrorCode::OutcomeUnknown),
];

/// A uniformly profiled two-node core plan.
fn core_plan() -> PublicPlanDocument {
    let node = |id, children, nanos| PublicPlanNode {
        id,
        name: format!("Op{id}"),
        args: vec![PublicPlanArg {
            name: "k".to_owned(),
            value: "v".to_owned(),
        }],
        children,
        profile: Some(PublicPlanProfile {
            rows: 3,
            work: 4,
            time_coarse: Duration::from_nanos(nanos),
        }),
    };
    PublicPlanDocument {
        segments: vec![node(0, vec![node(1, vec![], 458)], 294_750)],
    }
}

/// `core_plan`, written out on the wire side.
fn wire_plan() -> WirePlanDocument {
    let node = |id: u64, children, nanos: &str| WirePlanNode {
        id,
        name: format!("Op{id}"),
        args: vec![WirePlanArg {
            name: "k".to_owned(),
            value: "v".to_owned(),
        }],
        children,
        profile: Some(WirePlanProfile {
            rows: 3,
            work: 4,
            time_coarse: nanos.to_owned(),
        }),
    };
    WirePlanDocument {
        segments: vec![node(0, vec![node(1, vec![], "458")], "294750")],
    }
}

fn plain(id: u64, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        id,
        name: format!("Op{id}"),
        args: vec![],
        children,
        profile: None,
    }
}

fn timed(id: u64, time_coarse: &str, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 1,
            work: 1,
            time_coarse: time_coarse.to_owned(),
        }),
        ..plain(id, children)
    }
}

fn plan_of(segments: Vec<WirePlanNode>) -> WirePlanDocument {
    WirePlanDocument { segments }
}

/// A mixed plan whose durations are canonical.
fn mixed_plan() -> WirePlanDocument {
    plan_of(vec![timed(0, "5", vec![plain(1, vec![])])])
}

/// A mixed plan whose profiled node also carries a non-canonical duration.
fn mixed_non_canonical_plan() -> WirePlanDocument {
    plan_of(vec![timed(0, "05", vec![plain(1, vec![])])])
}

fn deep_plan() -> WirePlanDocument {
    let mut node = plain(MAX_NESTING_DEPTH as u64 + 1, vec![]);
    for id in (0..=MAX_NESTING_DEPTH as u64).rev() {
        node = plain(id, vec![node]);
    }
    plan_of(vec![node])
}

fn public(code: WireErrorCode) -> String {
    ErrorCode::from(code).public_message().to_owned()
}

/// An in-memory JSON failure, unconstrained by the strict decoder.
fn json(
    version: u32,
    code: WireErrorCode,
    message: &str,
    plan: Option<WirePlanDocument>,
) -> WireErrorResponse {
    WireErrorResponse {
        format_version: WireVersion(version),
        code,
        message: message.to_owned(),
        partial_plan: plan,
    }
}

/// A protobuf detail with a raw code; the plan goes through the production unchecked converter,
/// which keeps mixed and non-canonical plans as held.
fn detail(
    version: u32,
    code: i32,
    message: &str,
    plan: Option<&WirePlanDocument>,
) -> proto::ErrorDetail {
    proto::ErrorDetail {
        format_version: version,
        code,
        message: message.to_owned(),
        partial_plan: plan.map(|plan| {
            let mut batch =
                proto::wire_body_to_terminal_row_batch(&grax_wire::WireResponseBody::Plan {
                    plan: plan.clone(),
                });
            match batch.body.take() {
                Some(proto::row_batch::Body::Plan(plan)) => plan,
                _ => unreachable!("a plan body converts to a plan batch"),
            }
        }),
    }
}

fn wire_code(code: WireErrorCode) -> i32 {
    i32::from(proto::wire_error_code_to_proto(code))
}

/// `convert_failure` → bytes → `decode_error_response` → `consume_json_failure`.
fn json_pipeline(failure: &StatementFailure) -> Result<ConsumerFailure, ConsumerError> {
    let text = to_json(&convert_failure(failure)).unwrap();
    consume_json_failure(decode_error_response(text.as_bytes()).unwrap())
}

/// An `ErrorDetail` built as `grpc.rs:202-213` builds it → bytes → decode → `consume_proto_failure`.
fn proto_pipeline(
    code: ErrorCode,
    plan: Option<&WirePlanDocument>,
) -> Result<ConsumerFailure, ConsumerError> {
    let built = proto::ErrorDetail {
        format_version: grax_wire::WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(code))),
        message: code.public_message().to_owned(),
        partial_plan: plan.and_then(|plan| proto::wire_plan_document_to_proto_checked(plan).ok()),
    };
    let bytes = proto::encode_error_detail(&built);
    consume_proto_failure(&proto::ErrorDetail::decode(bytes.as_slice()).unwrap())
}

#[test]
fn json_and_proto_failures_fold_equal_for_every_code() {
    for (core, wire) in CODES {
        for with_plan in [false, true] {
            let failure = if with_plan {
                StatementFailure::with_partial_plan(core, core_plan())
            } else {
                StatementFailure::new(core)
            };
            let expected = ConsumerFailure {
                code: wire,
                message: core.public_message().to_owned(),
                partial_plan: with_plan.then(wire_plan),
            };
            let plan = with_plan.then(wire_plan);
            assert_eq!(json_pipeline(&failure), Ok(expected.clone()), "{core:?}");
            assert_eq!(
                proto_pipeline(core, plan.as_ref()),
                Ok(expected),
                "{core:?}"
            );
        }
    }
}

#[test]
fn non_canonical_messages_are_rejected_on_both_encodings() {
    for (_, code) in CODES {
        let canonical = public(code);
        let other = if code == WireErrorCode::InternalError {
            public(WireErrorCode::Busy)
        } else {
            public(WireErrorCode::InternalError)
        };
        let variants = [
            String::new(),
            canonical.to_uppercase(),
            format!("{canonical} "),
            format!("{canonical}: detail"),
            other,
            "not the canonical public message".to_owned(),
        ];
        for message in variants {
            let rejected = Err(ConsumerError::NonCanonicalFailureMessage { code });
            assert_eq!(
                consume_json_failure(json(WIRE_VERSION.0, code, &message, None)),
                rejected
            );
            assert_eq!(
                consume_proto_failure(&detail(WIRE_VERSION.0, wire_code(code), &message, None)),
                rejected
            );
        }
    }
    // remote_backend.rs:4045-4057: the text never reaches the error's Display.
    let planted = "secret request text";
    let error = consume_json_failure(json(
        WIRE_VERSION.0,
        WireErrorCode::InvalidQuery,
        planted,
        None,
    ))
    .unwrap_err();
    assert!(!error.to_string().contains(planted));
}

#[test]
fn partial_plans_are_checked_on_both_encodings() {
    let code = WireErrorCode::ResourceLimit;
    let message = public(code);
    let json_with = |plan| consume_json_failure(json(WIRE_VERSION.0, code, &message, Some(plan)));
    let proto_with = |plan: WirePlanDocument| {
        consume_proto_failure(&detail(
            WIRE_VERSION.0,
            wire_code(code),
            &message,
            Some(&plan),
        ))
    };
    assert_eq!(
        json_with(mixed_plan()),
        Err(ConsumerError::MixedPlanProfiles)
    );
    assert_eq!(
        proto_with(mixed_plan()),
        Err(ConsumerError::MixedPlanProfiles)
    );
    let too_deep = Err(ConsumerError::InvalidPayload(WireError::NestingTooDeep));
    assert_eq!(json_with(deep_plan()), too_deep);
    assert_eq!(proto_with(deep_plan()), too_deep);
    // A uniform plan with a non-canonical duration is rejected on both.
    let non_canonical = Err(ConsumerError::InvalidPayload(WireError::Codec(
        NON_CANONICAL.to_owned(),
    )));
    let uniform_bad = plan_of(vec![timed(0, "+7", vec![])]);
    assert_eq!(json_with(uniform_bad.clone()), non_canonical);
    assert_eq!(proto_with(uniform_bad), non_canonical);
    // Mixed and non-canonical: mixed wins for in-memory JSON only. Protobuf converts the plan
    // first, so the duration is reported.
    assert_eq!(
        json_with(mixed_non_canonical_plan()),
        Err(ConsumerError::MixedPlanProfiles)
    );
    assert_eq!(proto_with(mixed_non_canonical_plan()), non_canonical);
    // Empty and unprofiled plans are uniform.
    for plan in [
        plan_of(vec![]),
        plan_of(vec![plain(0, vec![plain(1, vec![])])]),
    ] {
        assert_eq!(
            json_with(plan.clone()).unwrap().partial_plan,
            Some(plan.clone())
        );
        assert_eq!(proto_with(plan.clone()).unwrap().partial_plan, Some(plan));
    }
}

#[test]
fn unsupported_versions_are_rejected_on_both_encodings() {
    let code = WireErrorCode::InvalidQuery;
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        assert_eq!(
            consume_json_failure(json(version, code, &public(code), None)),
            Err(ConsumerError::UnsupportedVersion)
        );
        assert_eq!(
            consume_proto_failure(&detail(version, wire_code(code), &public(code), None)),
            Err(ConsumerError::UnsupportedVersion)
        );
    }
}

#[test]
fn unknown_protobuf_codes_are_rejected() {
    for raw in [0, 43, -1, i32::MAX] {
        assert_eq!(
            consume_proto_failure(&detail(WIRE_VERSION.0, raw, "", None)),
            Err(ConsumerError::InvalidPayload(WireError::UnknownEnum)),
            "raw code {raw}"
        );
    }
}

#[test]
fn json_failure_precedence() {
    let code = WireErrorCode::Busy;
    // version > plan
    assert_eq!(
        consume_json_failure(json(1, code, "bad", Some(mixed_plan()))),
        Err(ConsumerError::UnsupportedVersion)
    );
    // plan > message
    assert_eq!(
        consume_json_failure(json(WIRE_VERSION.0, code, "bad", Some(mixed_plan()))),
        Err(ConsumerError::MixedPlanProfiles)
    );
    assert_eq!(
        consume_json_failure(json(WIRE_VERSION.0, code, "bad", Some(deep_plan()))),
        Err(ConsumerError::InvalidPayload(WireError::NestingTooDeep))
    );
}

#[test]
fn proto_failure_precedence() {
    let code = wire_code(WireErrorCode::Busy);
    // version > code
    assert_eq!(
        consume_proto_failure(&detail(WIRE_VERSION.0 + 1, 0, "bad", Some(&mixed_plan()))),
        Err(ConsumerError::UnsupportedVersion)
    );
    // code > plan
    assert_eq!(
        consume_proto_failure(&detail(WIRE_VERSION.0, 43, "bad", Some(&mixed_plan()))),
        Err(ConsumerError::InvalidPayload(WireError::UnknownEnum))
    );
    // plan > message, for both the conversion and the plan check
    assert_eq!(
        consume_proto_failure(&detail(WIRE_VERSION.0, code, "bad", Some(&mixed_plan()))),
        Err(ConsumerError::MixedPlanProfiles)
    );
    assert_eq!(
        consume_proto_failure(&detail(WIRE_VERSION.0, code, "bad", Some(&deep_plan()))),
        Err(ConsumerError::InvalidPayload(WireError::NestingTooDeep))
    );
}

#[test]
fn dropped_partial_plan_still_folds() {
    // grpc.rs:4712-4741: status_for drops an over-deep plan, and the detail still folds.
    assert_eq!(
        proto_pipeline(ErrorCode::ResourceLimit, Some(&deep_plan())),
        Ok(ConsumerFailure {
            code: WireErrorCode::ResourceLimit,
            message: ErrorCode::ResourceLimit.public_message().to_owned(),
            partial_plan: None,
        })
    );
    let within = plan_of(vec![plain(0, vec![plain(1, vec![])])]);
    assert_eq!(
        proto_pipeline(ErrorCode::ResourceLimit, Some(&within))
            .unwrap()
            .partial_plan,
        Some(within)
    );
}
