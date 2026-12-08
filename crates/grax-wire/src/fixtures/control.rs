//! The Control family's valid documents: the query handle, the cancel request and response, the
//! deadlines, the 7 terminal envelopes and a standalone capability advertisement, each with its
//! `grax.v1` twin where W4 converts it, and the `.ndjson` read streams, which have no twin.

use grax_core::ErrorCode;

use super::build::{json_case, ndjson_stream_case, protobuf_case};
use super::health_admin::advertisement;
use super::response::zero_handle;
use super::seed::HANDLE;
use super::{FixtureCase, FixtureFamily};
use crate::proto;
use crate::{
    WireCancelRequest, WireCancelResponse, WireCell, WireControlMetadata, WireEffectiveDeadline,
    WireErrorCode, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireQueryHandle,
    WireRequestedDeadline, WireTerminalBody, WireTerminalEnvelope, WireTerminalReason,
    WireTerminalStats, WireVersion,
};

use FixtureFamily::Control;

const REASONS: [(&str, WireTerminalReason); 5] = [
    ("deadline", WireTerminalReason::Deadline),
    ("cancelled", WireTerminalReason::Cancelled),
    ("disconnect", WireTerminalReason::Disconnect),
    (
        "administrative_termination",
        WireTerminalReason::AdministrativeTermination,
    ),
    ("commit_critical", WireTerminalReason::CommitCritical),
];

const EFFECTIVE: WireEffectiveDeadline = WireEffectiveDeadline {
    timeout_ms: 5_000,
    clamped: false,
};

pub(super) fn cases() -> Vec<FixtureCase> {
    let mut cases = Vec::new();
    document_cases(&mut cases);
    terminal_cases(&mut cases);
    stream_cases(&mut cases);
    cases
}

/// `present` carries the request's handle and an unclamped deadline, as the server's terminal does.
fn terminal(present: bool, body: WireTerminalBody) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: present.then(|| WireQueryHandle::from_bytes(HANDLE)),
        effective_deadline: present.then_some(EFFECTIVE),
        body,
    }
}

fn stats(rows_returned: u64) -> WireTerminalStats {
    WireTerminalStats { rows_returned }
}

/// The in-band error terminal comes only from a drive error, whose winner-free routes project
/// `InternalError` (`grax-server/src/http.rs` `ensure_error_winner`); an overflow instead severs the
/// body with no terminal. The consumer fold accepts only the code's public message.
fn error_body() -> WireTerminalBody {
    let code = WireErrorCode::InternalError;
    WireTerminalBody::Error {
        code,
        message: ErrorCode::from(code).public_message().to_owned(),
    }
}

/// The cancel documents are the spec examples (spec :242, :251) byte for byte.
fn document_cases(cases: &mut Vec<FixtureCase>) {
    let handle = WireQueryHandle::from_bytes(HANDLE);
    cases.push(json_case(Control, "query_handle", &handle));
    let twin = proto::wire_query_handle_to_proto(&handle);
    cases.push(protobuf_case(Control, "query_handle", &twin));

    let cancel = WireCancelRequest {
        format_version: WireVersion::CURRENT,
        handle: zero_handle(),
        control: WireControlMetadata::default(),
    };
    cases.push(json_case(Control, "cancel_request", &cancel));
    let twin = proto::wire_cancel_request_to_proto(&cancel);
    cases.push(protobuf_case(Control, "cancel_request", &twin));
    let acknowledged = WireCancelResponse {
        format_version: WireVersion::CURRENT,
    };
    cases.push(json_case(Control, "cancel_response", &acknowledged));
    let twin = proto::wire_cancel_response_to_proto(&acknowledged);
    cases.push(protobuf_case(Control, "cancel_response", &twin));

    // No W4 conversion exists for `RequestedDeadline`, so it has no twin.
    let requested = WireRequestedDeadline { timeout_ms: 5_000 };
    cases.push(json_case(Control, "deadline_requested", &requested));
    let clamped = WireEffectiveDeadline {
        timeout_ms: 30_000,
        clamped: true,
    };
    for (name, deadline) in [
        ("deadline_effective", EFFECTIVE),
        ("deadline_clamped", clamped),
    ] {
        cases.push(json_case(Control, name, &deadline));
        let twin = proto::wire_effective_deadline_to_proto(&deadline);
        cases.push(protobuf_case(Control, name, &twin));
    }

    let advertised = advertisement(&[("cap.fixture.example", &[("example", "fixture")])]);
    cases.push(json_case(Control, "capability_advertisement", &advertised));
    let twin = proto::wire_capability_advertisement_to_proto(&advertised);
    cases.push(protobuf_case(Control, "capability_advertisement", &twin));
}

/// `terminal_clean` has no handle or deadline; every other envelope has both.
fn terminal_cases(cases: &mut Vec<FixtureCase>) {
    let mut envelopes = vec![
        (
            "terminal_clean".to_owned(),
            terminal(false, WireTerminalBody::Clean { stats: stats(3) }),
        ),
        ("terminal_error".to_owned(), terminal(true, error_body())),
    ];
    for (name, reason) in REASONS {
        let body = WireTerminalBody::Reason {
            reason,
            stats: stats(1),
        };
        envelopes.push((format!("terminal_reason_{name}"), terminal(true, body)));
    }
    for (name, envelope) in envelopes {
        cases.push(json_case(Control, &name, &envelope));
        let twin = proto::wire_terminal_envelope_to_proto(&envelope);
        cases.push(protobuf_case(Control, &name, &twin));
    }
}

/// Each stream is a header, its rows, then the terminal record, as an HTTP NDJSON body carries it.
fn stream_cases(cases: &mut Vec<FixtureCase>) {
    let header = WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: vec!["n".to_owned()],
    });
    let row = |n| {
        WireNdjsonRecord::Row(WireNdjsonRow {
            values: vec![WireCell::Int(n)],
        })
    };
    let end = |body| WireNdjsonRecord::Terminal(terminal(true, body));
    let clean = |count| WireTerminalBody::Clean {
        stats: stats(count),
    };
    let mut streams = vec![
        (
            "stream_clean".to_owned(),
            vec![header.clone(), row(1), row(2), end(clean(2))],
        ),
        (
            "stream_mid_stream_error".to_owned(),
            vec![header.clone(), row(1), end(error_body())],
        ),
        (
            "stream_empty_rows".to_owned(),
            vec![header.clone(), end(clean(0))],
        ),
    ];
    for (name, reason) in REASONS {
        let body = WireTerminalBody::Reason {
            reason,
            stats: stats(1),
        };
        streams.push((
            format!("stream_reason_{name}"),
            vec![header.clone(), row(1), end(body)],
        ));
    }
    for (name, records) in streams {
        cases.push(ndjson_stream_case(Control, &name, &records));
    }
}
