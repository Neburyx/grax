//! The Error family: one `WireErrorResponse` per `WireErrorCode`, each with the `ErrorDetail` twin
//! the gRPC adapter sends (`grax-server/src/grpc.rs` `status_for`).

use grax_core::ErrorCode;

use super::build::{json_case, protobuf_bytes_case};
use super::{FixtureCase, FixtureFamily};
use crate::proto::{self, ErrorDetail};
use crate::{
    to_json, WireErrorCode, WireErrorResponse, WirePlanDocument, WirePlanNode, WireVersion,
    WIRE_VERSION,
};

/// The listed codes; the `match` has no wildcard, so a variant left out fails to compile here.
macro_rules! all_wire_error_codes_exhaustive {
    ($($code:ident),+ $(,)?) => {{
        let codes = [$(WireErrorCode::$code),+];
        for code in codes {
            match code {
                $(WireErrorCode::$code)|+ => {}
            }
        }
        codes
    }};
}

pub(super) fn cases() -> Vec<FixtureCase> {
    let codes = all_wire_error_codes_exhaustive!(
        SyntaxError,
        UnsupportedStatement,
        UnsupportedVersion,
        ResourceLimit,
        UndefinedVariable,
        UnknownFunction,
        InvalidQuery,
        UnknownParameter,
        InvalidArgument,
        TypeError,
        DdlRequiresAutoCommit,
        RequestTooLarge,
        WriteTooLarge,
        ArithmeticOverflow,
        CapacityError,
        Cancelled,
        DeadlineExceeded,
        Busy,
        DatabaseBusy,
        SchedulerAlreadyRunning,
        SchedulerPanicked,
        AlreadyServing,
        InvalidConfiguration,
        UnsupportedFile,
        MigrationRequired,
        IoError,
        CodecError,
        Corruption,
        NodeNotFound,
        EdgeNotFound,
        MissingEndpoint,
        NodeHasEdges,
        IndexEncodingError,
        IndexAlreadyExists,
        IndexNotFound,
        IndexJobNotFound,
        InternalError,
        ResponseBufferOverflow,
        SchedulerStopped,
        StorageUnavailable,
        NotPermitted,
        OutcomeUnknown,
    );
    let mut cases = Vec::new();
    for code in codes {
        let name = snake_case(code);
        let message = ErrorCode::from(code).public_message().to_owned();
        let response = WireErrorResponse {
            format_version: WireVersion::CURRENT,
            code,
            message: message.clone(),
            partial_plan: None,
        };
        cases.push(json_case(FixtureFamily::Error, &name, &response));
        let detail = ErrorDetail {
            format_version: WIRE_VERSION.0,
            code: i32::from(proto::wire_error_code_to_proto(code)),
            message,
            partial_plan: None,
        };
        cases.push(protobuf_bytes_case(
            FixtureFamily::Error,
            &name,
            proto::encode_error_detail(&detail),
        ));
    }
    deadline_with_partial_plan(&mut cases);
    cases
}

/// A deadline that passed before commit, with the plan the statement would have run.
fn deadline_with_partial_plan(cases: &mut Vec<FixtureCase>) {
    let name = "deadline_exceeded_with_partial_plan";
    let code = WireErrorCode::DeadlineExceeded;
    let message = ErrorCode::from(code).public_message().to_owned();
    let plan = WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 0,
            name: "Unit".to_owned(),
            args: Vec::new(),
            children: Vec::new(),
            profile: None,
        }],
    };
    let detail = ErrorDetail {
        format_version: WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(code)),
        message: message.clone(),
        partial_plan: Some(
            proto::wire_plan_document_to_proto_checked(&plan).expect("a shallow plan converts"),
        ),
    };
    let response = WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code,
        message,
        partial_plan: Some(plan),
    };
    cases.push(json_case(FixtureFamily::Error, name, &response));
    cases.push(protobuf_bytes_case(
        FixtureFamily::Error,
        name,
        proto::encode_error_detail(&detail),
    ));
}

/// The wire spelling (`"SYNTAX_ERROR"`), unquoted and lower-cased.
fn snake_case(code: WireErrorCode) -> String {
    to_json(&code)
        .expect("every error code encodes")
        .trim_matches('"')
        .to_ascii_lowercase()
}
