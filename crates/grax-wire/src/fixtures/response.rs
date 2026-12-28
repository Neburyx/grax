//! The Response family (buffered success bodies, each with its unary `RowBatch` twin except `rows`)
//! and the NDJSON family (one record per file, each with the `RowBatch` frame the gRPC `Run` stream
//! sends for it).

use super::build::{json_case, protobuf_case};
use super::seed::checked;
use super::{FixtureCase, FixtureFamily};
use crate::proto::{self, row_batch, RowBatch, RunHeader};
use crate::{
    WireCell, WireIndexJobState, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WirePlanArg,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle, WireResponse,
    WireResponseBody, WireStats, WireTerminalBody, WireTerminalEnvelope, WireTerminalStats,
    WireVersion, WIRE_VERSION,
};

pub(super) fn cases() -> Vec<FixtureCase> {
    let mut cases = Vec::new();
    response_cases(&mut cases);
    ndjson_cases(&mut cases);
    cases
}

/// The spec examples' handle, `"AAAAAAAAAAAAAAAAAAAAAA"`.
pub(super) fn zero_handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes([0; 16])
}

/// `ddl`, `plan` and `committed` are the spec examples (spec :412, :365, :370) byte for byte.
fn response_cases(cases: &mut Vec<FixtureCase>) {
    // The body of `RETURN 1 AS n`.
    let rows = WireResponseBody::Rows {
        columns: vec!["n".to_owned()],
        rows: vec![vec![WireCell::Int(1)]],
        stats: WireStats { rows_returned: 1 },
    };
    let write = WireResponseBody::Write {
        columns: vec!["created".to_owned()],
        rows: vec![vec![WireCell::Int(1)]],
        stats: WireStats { rows_returned: 1 },
    };
    let profile = |time_coarse: &str| {
        Some(WirePlanProfile {
            rows: 1,
            work: 0,
            time_coarse: time_coarse.to_owned(),
        })
    };
    let node = |id, name: &str, children, profile| WirePlanNode {
        id,
        name: name.to_owned(),
        args: Vec::new(),
        children,
        profile,
    };
    let plan = WirePlanDocument {
        segments: vec![node(
            0,
            "Create",
            vec![node(1, "Unit", Vec::new(), profile("458"))],
            profile("294750"),
        )],
    };
    let ddl = WireResponseBody::Ddl {
        job_id: 0,
        index_id: 0,
        generation: 0,
        state: WireIndexJobState::Building,
    };
    let handle = Some(zero_handle());
    // (name, handle, body, has a unary twin): a `Rows` body is never unary (W5 F2).
    let bodies = [
        ("rows", handle.clone(), rows, false),
        ("write", handle.clone(), write, true),
        ("ddl", None, ddl, true),
        (
            "plan",
            handle.clone(),
            WireResponseBody::Plan { plan },
            true,
        ),
        (
            "committed",
            handle.clone(),
            WireResponseBody::Committed,
            true,
        ),
        (
            "plan_with_args",
            handle,
            WireResponseBody::Plan {
                plan: plan_with_args(),
            },
            true,
        ),
    ];
    for (name, handle, body, twinned) in bodies {
        if twinned {
            let batch = proto::wire_body_to_terminal_row_batch_checked(&body)
                .expect("every twinned response body converts");
            cases.push(protobuf_case(FixtureFamily::Response, name, &batch));
        }
        let response = WireResponse {
            format_version: WireVersion::CURRENT,
            handle,
            effective_deadline: None,
            body,
        };
        cases.push(json_case(FixtureFamily::Response, name, &response));
    }
}

/// A plan whose operator has an argument.
fn plan_with_args() -> WirePlanDocument {
    WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 0,
            name: "NodeByLabelScan".to_owned(),
            args: vec![WirePlanArg {
                name: "label".to_owned(),
                value: "Person".to_owned(),
            }],
            children: Vec::new(),
            profile: None,
        }],
    }
}

/// Each twin is framed as `grax-server/src/grpc.rs` frames the `Run` stream: header, bounded rows
/// of checked cells, then the terminal envelope, each with no outer handle.
fn ndjson_cases(cases: &mut Vec<FixtureCase>) {
    let columns = vec!["n".to_owned()];
    let values = vec![WireCell::Int(1)];
    let row = proto::Row {
        values: values.iter().map(checked).collect(),
    };
    let terminal = WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: Some(zero_handle()),
        effective_deadline: None,
        body: WireTerminalBody::Clean {
            stats: WireTerminalStats { rows_returned: 3 },
        },
    };
    let records = [
        (
            "header",
            row_batch::Body::Header(RunHeader {
                columns: columns.clone(),
            }),
            WireNdjsonRecord::Header(WireNdjsonHeader {
                format_version: WireVersion::CURRENT,
                columns,
            }),
        ),
        (
            "row",
            row_batch::Body::Rows(proto::Rows { rows: vec![row] }),
            WireNdjsonRecord::Row(WireNdjsonRow { values }),
        ),
        (
            "terminal_clean",
            row_batch::Body::Terminal(proto::wire_terminal_envelope_to_proto(&terminal)),
            WireNdjsonRecord::Terminal(terminal),
        ),
    ];
    for (name, body, record) in records {
        cases.push(json_case(FixtureFamily::Ndjson, name, &record));
        let batch = RowBatch {
            format_version: WIRE_VERSION.0,
            handle: None,
            body: Some(body),
        };
        cases.push(protobuf_case(FixtureFamily::Ndjson, name, &batch));
    }
}
