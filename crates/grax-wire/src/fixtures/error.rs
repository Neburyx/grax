//! The Error family: one `WireErrorResponse` per `WireErrorCode`, each with the `ErrorDetail` twin
//! the gRPC adapter sends (`grax-server/src/grpc.rs` `status_for`).

use grax_core::ErrorCode;

use super::build::{json_case, protobuf_bytes_case};
use super::{FixtureCase, FixtureFamily};
use crate::proto::{self, ErrorDetail};
use crate::{to_json, WireErrorCode, WireErrorResponse, WireVersion, WIRE_VERSION};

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
    cases
}

/// The wire spelling (`"SYNTAX_ERROR"`), unquoted and lower-cased.
fn snake_case(code: WireErrorCode) -> String {
    to_json(&code)
        .expect("every error code encodes")
        .trim_matches('"')
        .to_ascii_lowercase()
}
