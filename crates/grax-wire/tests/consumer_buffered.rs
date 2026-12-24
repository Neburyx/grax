//! W5 criterion 2a: `consume_json_response` folds the five buffered bodies, and its checks run in
//! the order version, cells, table, plan.

use grax_core::{DatabaseId, NodeId};
use grax_wire::WIRE_VERSION;
use grax_wire::{
    consume_json_response, decode_response, ConsumerError, ConsumerOutcome, ReadStreamViolation,
    WireCell, WireEffectiveDeadline, WireError, WireErrorCode, WireIndexJobState, WirePath,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle, WireResponse,
    WireResponseBody, WireStats, WireVersion, MAX_NESTING_DEPTH, MAX_VALUE_BYTES,
};

/// `plan.rs` `NON_CANONICAL_TIME_COARSE` (crate-private).
const NON_CANONICAL: &str = "time_coarse is not a canonical u128 decimal string";

fn response(version: u32, body: WireResponseBody) -> WireResponse {
    WireResponse {
        format_version: WireVersion(version),
        handle: Some(WireQueryHandle::from_bytes([7; 16])),
        effective_deadline: Some(WireEffectiveDeadline {
            timeout_ms: 30_000,
            clamped: true,
        }),
        body,
    }
}

fn consume(body: WireResponseBody) -> Result<ConsumerOutcome, ConsumerError> {
    consume_json_response(response(WIRE_VERSION.0, body))
}

fn columns(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("c{i}")).collect()
}

fn rows_body(width: usize, rows: Vec<Vec<WireCell>>, rows_returned: u64) -> WireResponseBody {
    WireResponseBody::Rows {
        columns: columns(width),
        rows,
        stats: WireStats { rows_returned },
    }
}

fn write_body(width: usize, rows: Vec<Vec<WireCell>>, rows_returned: u64) -> WireResponseBody {
    WireResponseBody::Write {
        columns: columns(width),
        rows,
        stats: WireStats { rows_returned },
    }
}

fn ddl_body() -> WireResponseBody {
    WireResponseBody::Ddl {
        job_id: 3,
        index_id: 4,
        generation: 5,
        state: WireIndexJobState::Dropping,
    }
}

fn plan_body(segments: Vec<WirePlanNode>) -> WireResponseBody {
    WireResponseBody::Plan {
        plan: WirePlanDocument { segments },
    }
}

fn node(id: u64, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        id,
        name: format!("Op{id}"),
        args: vec![],
        children,
        profile: None,
    }
}

fn profiled(id: u64, time_coarse: &str, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 1,
            work: 2,
            time_coarse: time_coarse.to_owned(),
        }),
        ..node(id, children)
    }
}

/// A plan root whose deepest node sits at `depth`; profiled throughout when `profile` is set.
fn plan_chain(depth: usize, profile: bool) -> WirePlanNode {
    let make = |id: u64, children| {
        if profile {
            profiled(id, "1", children)
        } else {
            node(id, children)
        }
    };
    let mut root = make(depth as u64, vec![]);
    for id in (0..depth as u64).rev() {
        root = make(id, vec![root]);
    }
    root
}

/// A cell whose innermost value sits at `depth`.
fn nested_list(depth: usize, leaf: WireCell) -> WireCell {
    (0..depth).fold(leaf, |cell, _| WireCell::List(vec![cell]))
}

fn bad_path() -> WireCell {
    WireCell::Path(WirePath {
        db: DatabaseId(0x1234),
        nodes: vec![NodeId(1)],
        edges: vec![grax_core::EdgeId(9)],
    })
}

/// A string cell whose canonical JSON (the quotes included) is exactly `bytes` long.
fn str_encoding_to(bytes: usize) -> WireCell {
    WireCell::Str("a".repeat(bytes - 2))
}

fn invalid(e: WireError) -> Result<ConsumerOutcome, ConsumerError> {
    Err(ConsumerError::InvalidPayload(e))
}

#[test]
fn each_body_folds_to_its_outcome() {
    let table = || vec![vec![WireCell::Int(1), WireCell::Null]];
    assert_eq!(
        consume(rows_body(2, table(), 1)),
        Ok(ConsumerOutcome::Rows {
            columns: columns(2),
            rows: table(),
            rows_returned: 1,
        })
    );
    assert_eq!(
        consume(write_body(2, table(), 1)),
        Ok(ConsumerOutcome::Write {
            columns: columns(2),
            rows: table(),
            rows_returned: 1,
        })
    );
    assert_eq!(
        consume(rows_body(3, vec![], 0)),
        Ok(ConsumerOutcome::Rows {
            columns: columns(3),
            rows: vec![],
            rows_returned: 0,
        })
    );
    assert_eq!(
        consume(ddl_body()),
        Ok(ConsumerOutcome::Ddl {
            job_id: 3,
            index_id: 4,
            generation: 5,
            state: WireIndexJobState::Dropping,
        })
    );
    let plan = WirePlanDocument {
        segments: vec![profiled(0, "294750", vec![profiled(1, "458", vec![])])],
    };
    assert_eq!(
        consume(WireResponseBody::Plan { plan: plan.clone() }),
        Ok(ConsumerOutcome::Plan { plan })
    );
    assert_eq!(
        consume(WireResponseBody::Committed),
        Ok(ConsumerOutcome::Committed)
    );

    // The decoded spec and consumer goldens (`success_response.rs`) fold the same way.
    let decoded = |text: &str| consume_json_response(decode_response(text.as_bytes()).unwrap());
    assert_eq!(
        decoded(
            r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"rows","columns":["expr"],"rows":[[1]],"stats":{"rows_returned":1}}}"#
        ),
        Ok(ConsumerOutcome::Rows {
            columns: vec!["expr".to_owned()],
            rows: vec![vec![WireCell::Int(1)]],
            rows_returned: 1,
        })
    );
    assert_eq!(
        decoded(
            r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"committed"}}"#
        ),
        Ok(ConsumerOutcome::Committed)
    );
    assert!(matches!(
        decoded(
            r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":0,"name":"Create","args":[],"children":[{"id":1,"name":"Unit","args":[],"children":[],"profile":{"rows":1,"work":0,"time_coarse":"458"}}],"profile":{"rows":1,"work":0,"time_coarse":"294750"}}]}}}"#
        ),
        Ok(ConsumerOutcome::Plan { .. })
    ));
}

#[test]
fn version_is_checked_first() {
    let bad_cell = || vec![vec![bad_path()]];
    let mixed = || plan_body(vec![profiled(0, "+1", vec![node(1, vec![])])]);
    let bodies = [
        rows_body(1, vec![vec![WireCell::Int(1)]], 1),
        rows_body(1, bad_cell(), 9),
        write_body(1, bad_cell(), 9),
        rows_body(2, vec![vec![WireCell::Null]], 5),
        ddl_body(),
        plan_body(vec![]),
        mixed(),
        plan_body(vec![plan_chain(MAX_NESTING_DEPTH + 1, false)]),
        WireResponseBody::Committed,
    ];
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        for body in bodies.clone() {
            assert_eq!(
                consume_json_response(response(version, body.clone())),
                Err(ConsumerError::UnsupportedVersion),
                "version {version}, body {body:?}"
            );
        }
    }
}

#[test]
fn cell_validity_precedes_the_table_checks() {
    // A bad cell wins over a wrong width and a wrong count, on both lanes.
    for make in [rows_body, write_body] {
        assert_eq!(
            consume(make(3, vec![vec![bad_path()]], 7)),
            invalid(WireError::InvalidEntity)
        );
        let deep = nested_list(MAX_NESTING_DEPTH + 1, WireCell::Int(0));
        assert_eq!(
            consume(make(3, vec![vec![deep]], 7)),
            invalid(WireError::NestingTooDeep)
        );
    }
    // The deepest accepted cell passes.
    let at_limit = nested_list(MAX_NESTING_DEPTH, WireCell::Int(0));
    assert!(consume(rows_body(1, vec![vec![at_limit]], 1)).is_ok());
    // A bad cell in a later row still wins over an earlier row's width.
    assert_eq!(
        consume(rows_body(
            1,
            vec![vec![], vec![WireCell::Int(1), bad_path()]],
            2
        )),
        invalid(WireError::InvalidEntity)
    );
    // Cells are checked in row order: the first fault reported is the first in the table.
    let deep = nested_list(MAX_NESTING_DEPTH + 1, WireCell::Int(0));
    assert_eq!(
        consume(rows_body(1, vec![vec![deep.clone()], vec![bad_path()]], 2)),
        invalid(WireError::NestingTooDeep)
    );
    assert_eq!(
        consume(rows_body(1, vec![vec![bad_path()], vec![deep]], 2)),
        invalid(WireError::InvalidEntity)
    );
}

#[test]
fn json_size_check_follows_validation() {
    // Exactly MAX_VALUE_BYTES passes; one byte more is ValueTooLarge (Q4), not the
    // response-direction ResponseBufferOverflow.
    let at_cap = str_encoding_to(MAX_VALUE_BYTES);
    assert_eq!(serde_json::to_vec(&at_cap).unwrap().len(), MAX_VALUE_BYTES);
    assert!(consume(rows_body(1, vec![vec![at_cap]], 1)).is_ok());
    for make in [rows_body, write_body] {
        let over = str_encoding_to(MAX_VALUE_BYTES + 1);
        assert_eq!(
            consume(make(1, vec![vec![over]], 1)),
            invalid(WireError::ValueTooLarge)
        );
    }
    // The limit is per top-level cell: a list whose element alone is at the cap is over it.
    let wrapped = WireCell::List(vec![str_encoding_to(MAX_VALUE_BYTES)]);
    assert_eq!(
        consume(rows_body(1, vec![vec![wrapped]], 1)),
        invalid(WireError::ValueTooLarge)
    );
    // Size is per cell, never per row: two cells near the cap pass together.
    let near = || str_encoding_to(MAX_VALUE_BYTES - 8);
    assert!(consume(rows_body(2, vec![vec![near(), near()]], 1)).is_ok());
    // validate() runs first: an over-deep and oversize cell is NestingTooDeep, an invalid path
    // beside an oversize string is InvalidEntity.
    let deep_and_big = nested_list(MAX_NESTING_DEPTH + 1, str_encoding_to(MAX_VALUE_BYTES + 1));
    assert_eq!(
        consume(rows_body(1, vec![vec![deep_and_big]], 1)),
        invalid(WireError::NestingTooDeep)
    );
    let path_and_big = WireCell::List(vec![str_encoding_to(MAX_VALUE_BYTES + 1), bad_path()]);
    assert_eq!(
        consume(rows_body(1, vec![vec![path_and_big]], 1)),
        invalid(WireError::InvalidEntity)
    );
    // Oversize wins over the table checks.
    let over = str_encoding_to(MAX_VALUE_BYTES + 1);
    assert_eq!(
        consume(rows_body(4, vec![vec![over]], 9)),
        invalid(WireError::ValueTooLarge)
    );
}

#[test]
fn table_checks_report_width_then_count() {
    for make in [rows_body, write_body] {
        // A short row and a long row, with exact fields; the first ragged row is reported.
        assert_eq!(
            consume(make(2, vec![vec![WireCell::Int(1)]], 1)),
            Err(ConsumerError::RowWidthMismatch {
                row: 0,
                expected: 2,
                actual: 1,
            })
        );
        let ok_row = || vec![WireCell::Int(1), WireCell::Int(2)];
        assert_eq!(
            consume(make(
                2,
                vec![
                    ok_row(),
                    vec![WireCell::Null, WireCell::Null, WireCell::Null],
                    vec![],
                ],
                3
            )),
            Err(ConsumerError::RowWidthMismatch {
                row: 1,
                expected: 2,
                actual: 3,
            })
        );
        // Width is reported before a wrong count.
        assert_eq!(
            consume(make(2, vec![ok_row(), vec![]], 9)),
            Err(ConsumerError::RowWidthMismatch {
                row: 1,
                expected: 2,
                actual: 0,
            })
        );
        // Count in both directions.
        assert_eq!(
            consume(make(2, vec![ok_row(), ok_row()], 1)),
            Err(ConsumerError::RowCountMismatch {
                declared: 1,
                actual: 2,
            })
        );
        assert_eq!(
            consume(make(2, vec![], 1)),
            Err(ConsumerError::RowCountMismatch {
                declared: 1,
                actual: 0,
            })
        );
    }
    // remote_backend.rs:4077-4089.
    assert_eq!(
        consume(rows_body(1, vec![vec![WireCell::Int(1)]], 5)),
        Err(ConsumerError::RowCountMismatch {
            declared: 5,
            actual: 1,
        })
    );
    // Zero columns with empty rows is consistent.
    assert!(consume(rows_body(0, vec![vec![], vec![]], 2)).is_ok());
}

#[test]
fn plan_check_reports_mixed_before_durations() {
    let mixed = Err(ConsumerError::MixedPlanProfiles);
    // Uniform plans pass: empty, all unprofiled, all profiled across segments.
    assert!(consume(plan_body(vec![])).is_ok());
    assert!(consume(plan_body(vec![
        node(0, vec![node(1, vec![])]),
        node(2, vec![])
    ]))
    .is_ok());
    assert!(consume(plan_body(vec![
        profiled(
            0,
            "0",
            vec![profiled(
                1,
                "340282366920938463463374607431768211455",
                vec![]
            )]
        ),
        profiled(2, "7", vec![]),
    ]))
    .is_ok());
    // Mixed within one tree, in either direction, and across segments.
    assert_eq!(
        consume(plan_body(vec![profiled(0, "1", vec![node(1, vec![])])])),
        mixed
    );
    assert_eq!(
        consume(plan_body(vec![node(0, vec![profiled(1, "1", vec![])])])),
        mixed
    );
    assert_eq!(
        consume(plan_body(vec![profiled(0, "1", vec![]), node(1, vec![])])),
        mixed
    );
    // Non-canonical durations on a uniform plan, at the root and deep in the tree.
    for text in [
        "+1",
        "01",
        "x",
        "",
        "-1",
        "340282366920938463463374607431768211456",
    ] {
        assert_eq!(
            consume(plan_body(vec![profiled(0, text, vec![])])),
            invalid(WireError::Codec(NON_CANONICAL.to_owned())),
            "{text:?}"
        );
        assert_eq!(
            consume(plan_body(vec![
                profiled(0, "1", vec![]),
                profiled(1, "2", vec![profiled(2, text, vec![])]),
            ])),
            invalid(WireError::Codec(NON_CANONICAL.to_owned())),
            "{text:?}"
        );
    }
    // Mixed wins over a non-canonical duration (in-memory JSON).
    assert_eq!(
        consume(plan_body(vec![profiled(0, "01", vec![node(1, vec![])])])),
        mixed
    );
    // Depth comes first: an over-deep plan that is also mixed is NestingTooDeep.
    let mut deep = plan_chain(MAX_NESTING_DEPTH + 1, true);
    deep.profile = None;
    assert_eq!(
        consume(plan_body(vec![deep])),
        invalid(WireError::NestingTooDeep)
    );
    assert!(consume(plan_body(vec![plan_chain(MAX_NESTING_DEPTH, true)])).is_ok());
}

#[test]
fn display_is_fixed_text() {
    let cases = [
        (
            ConsumerError::UnsupportedVersion,
            "unsupported wire format version",
        ),
        (
            ConsumerError::InvalidPayload(WireError::ValueTooLarge),
            "invalid consumer payload: value exceeds the maximum encoded size",
        ),
        (
            ConsumerError::MalformedReadStream {
                reason: ReadStreamViolation::MissingHeader,
            },
            "malformed read stream: missing header",
        ),
        (
            ConsumerError::MalformedReadStream {
                reason: ReadStreamViolation::DuplicateHeader,
            },
            "malformed read stream: duplicate header",
        ),
        (
            ConsumerError::MalformedReadStream {
                reason: ReadStreamViolation::MissingTerminal,
            },
            "malformed read stream: missing terminal",
        ),
        (
            ConsumerError::MalformedReadStream {
                reason: ReadStreamViolation::TrailingRecords,
            },
            "malformed read stream: records after the terminal",
        ),
        (
            ConsumerError::RowCountMismatch {
                declared: 5,
                actual: 1,
            },
            "declared row count differs from the rows delivered",
        ),
        (
            ConsumerError::RowWidthMismatch {
                row: 3,
                expected: 2,
                actual: 1,
            },
            "row width differs from the column count",
        ),
        (
            ConsumerError::MixedPlanProfiles,
            "plan mixes profiled and unprofiled nodes",
        ),
        (
            ConsumerError::NonCanonicalFailureMessage {
                code: WireErrorCode::InvalidQuery,
            },
            "failure message is not the code's public message",
        ),
        (ConsumerError::UnexpectedRowBatch, "unexpected row batch"),
    ];
    for (error, text) in &cases {
        assert_eq!(error.to_string(), *text);
        let boxed: Box<dyn std::error::Error> = Box::new(error.clone());
        assert!(boxed.source().is_none());
    }
    // Field values never reach the text.
    for (a, b) in [
        (
            ConsumerError::RowCountMismatch {
                declared: 5,
                actual: 1,
            },
            ConsumerError::RowCountMismatch {
                declared: u64::MAX,
                actual: 0,
            },
        ),
        (
            ConsumerError::RowWidthMismatch {
                row: 0,
                expected: 0,
                actual: 0,
            },
            ConsumerError::RowWidthMismatch {
                row: usize::MAX,
                expected: 7,
                actual: 9,
            },
        ),
        (
            ConsumerError::NonCanonicalFailureMessage {
                code: WireErrorCode::InvalidQuery,
            },
            ConsumerError::NonCanonicalFailureMessage {
                code: WireErrorCode::SchedulerStopped,
            },
        ),
    ] {
        assert_eq!(a.to_string(), b.to_string());
    }
}
