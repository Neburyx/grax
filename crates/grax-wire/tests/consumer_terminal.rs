//! W5 criteria 3a and 1-ii: `fold_terminal_envelope` and `consume_proto_terminal`, which is exactly
//! `proto_to_terminal_envelope` followed by the fold.

use grax_core::ErrorCode;
use grax_wire::proto::{self, terminal_envelope};
use grax_wire::WIRE_VERSION;
use grax_wire::{
    consume_proto_terminal, decode_terminal_envelope, fold_terminal_envelope, to_json,
    ConsumerError, ConsumerFailure, ConsumerTerminal, TerminalFoldOutcome, WireEffectiveDeadline,
    WireError, WireErrorCode, WireQueryHandle, WireTerminalBody, WireTerminalEnvelope,
    WireTerminalReason, WireTerminalStats, WireVersion,
};

const REASONS: [WireTerminalReason; 5] = [
    WireTerminalReason::Deadline,
    WireTerminalReason::Cancelled,
    WireTerminalReason::Disconnect,
    WireTerminalReason::AdministrativeTermination,
    WireTerminalReason::CommitCritical,
];

/// A sample of wire codes across the table, including the first, the last and `UNKNOWN_FUNCTION`.
const CODES: [WireErrorCode; 6] = [
    WireErrorCode::SyntaxError,
    WireErrorCode::UnknownFunction,
    WireErrorCode::DeadlineExceeded,
    WireErrorCode::InternalError,
    WireErrorCode::ResponseBufferOverflow,
    WireErrorCode::SchedulerStopped,
];

fn public(code: WireErrorCode) -> String {
    ErrorCode::from(code).public_message().to_owned()
}

fn envelope(version: u32, body: WireTerminalBody) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion(version),
        handle: None,
        effective_deadline: None,
        body,
    }
}

fn clean(rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Clean {
        stats: WireTerminalStats { rows_returned },
    }
}

fn reason(reason: WireTerminalReason, rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Reason {
        reason,
        stats: WireTerminalStats { rows_returned },
    }
}

fn error(code: WireErrorCode, message: &str) -> WireTerminalBody {
    WireTerminalBody::Error {
        code,
        message: message.to_owned(),
    }
}

/// Every terminal body: `Clean`, a canonical `Error`, and the five `Reason`s.
fn bodies() -> Vec<WireTerminalBody> {
    let mut bodies = vec![
        clean(7),
        error(
            WireErrorCode::DeadlineExceeded,
            &public(WireErrorCode::DeadlineExceeded),
        ),
    ];
    bodies.extend(REASONS.iter().zip(1..).map(|(r, n)| reason(*r, n)));
    bodies
}

fn failure(code: WireErrorCode) -> TerminalFoldOutcome {
    TerminalFoldOutcome::Failure(ConsumerFailure {
        code,
        message: public(code),
        partial_plan: None,
    })
}

/// The mapping, spelled out: only the version fault changes vocabulary.
fn routed(e: WireError) -> ConsumerError {
    match e {
        WireError::UnsupportedVersion => ConsumerError::UnsupportedVersion,
        other => ConsumerError::InvalidPayload(other),
    }
}

/// The right-hand side of criterion 1-ii.
fn composed(t: &proto::TerminalEnvelope) -> Result<TerminalFoldOutcome, ConsumerError> {
    proto::proto_to_terminal_envelope(t)
        .map_err(routed)
        .and_then(fold_terminal_envelope)
}

fn proto_envelope(version: u32, body: Option<terminal_envelope::Body>) -> proto::TerminalEnvelope {
    proto::TerminalEnvelope {
        format_version: version,
        handle: None,
        effective_deadline: None,
        body,
    }
}

#[test]
fn clean_and_reason_terminals_fold_with_their_row_counts() {
    for rows in [0, 1, u64::MAX] {
        assert_eq!(
            fold_terminal_envelope(envelope(WIRE_VERSION.0, clean(rows))),
            Ok(TerminalFoldOutcome::Terminal(ConsumerTerminal::Clean {
                rows_returned: rows
            }))
        );
        for r in REASONS {
            assert_eq!(
                fold_terminal_envelope(envelope(WIRE_VERSION.0, reason(r, rows))),
                Ok(TerminalFoldOutcome::Terminal(ConsumerTerminal::Reason {
                    reason: r,
                    rows_returned: rows,
                }))
            );
        }
    }
}

#[test]
fn canonical_error_terminals_fold_to_failures() {
    for code in CODES {
        let mut with_metadata = envelope(WIRE_VERSION.0, error(code, &public(code)));
        with_metadata.handle = Some(WireQueryHandle::from_bytes([1; 16]));
        with_metadata.effective_deadline = Some(WireEffectiveDeadline {
            timeout_ms: 5,
            clamped: false,
        });
        assert_eq!(fold_terminal_envelope(with_metadata), Ok(failure(code)));
    }
}

#[test]
fn non_canonical_error_terminal_is_rejected() {
    // remote_backend.rs:4109-4117.
    let malformed = envelope(
        WIRE_VERSION.0,
        error(
            WireErrorCode::DeadlineExceeded,
            "not the canonical public message",
        ),
    );
    let result = fold_terminal_envelope(malformed);
    assert_eq!(
        result,
        Err(ConsumerError::NonCanonicalFailureMessage {
            code: WireErrorCode::DeadlineExceeded
        })
    );
    assert!(!result.unwrap_err().to_string().contains("canonical public"));
    // Another code's message is not this code's message.
    assert_eq!(
        fold_terminal_envelope(envelope(
            WIRE_VERSION.0,
            error(WireErrorCode::Busy, &public(WireErrorCode::InternalError))
        )),
        Err(ConsumerError::NonCanonicalFailureMessage {
            code: WireErrorCode::Busy
        })
    );
}

#[test]
fn terminal_version_is_checked_first() {
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        for body in bodies()
            .into_iter()
            .chain([error(WireErrorCode::Busy, "bad")])
        {
            assert_eq!(
                fold_terminal_envelope(envelope(version, body)),
                Err(ConsumerError::UnsupportedVersion),
                "version {version}"
            );
        }
    }
}

#[test]
fn decoded_terminals_fold_from_json_bytes() {
    // remote_backend.rs:1817-1823: decode_terminal_envelope, then the fold.
    for body in bodies() {
        let held = envelope(WIRE_VERSION.0, body);
        let text = to_json(&held).unwrap();
        let decoded = decode_terminal_envelope(text.as_bytes()).unwrap();
        assert_eq!(
            fold_terminal_envelope(decoded),
            fold_terminal_envelope(held)
        );
    }
    let text = r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"error","code":"DEADLINE_EXCEEDED","message":"not the canonical public message"}}"#;
    let decoded = decode_terminal_envelope(text.as_bytes()).unwrap();
    assert_eq!(
        fold_terminal_envelope(decoded).map_err(|e| e.to_string()),
        Err("failure message is not the code's public message".to_owned())
    );
}

#[test]
fn proto_terminal_equals_conversion_then_fold() {
    let handles = [None, Some(WireQueryHandle::from_bytes([9; 16]))];
    let deadlines = [
        None,
        Some(WireEffectiveDeadline {
            timeout_ms: 1_000,
            clamped: true,
        }),
    ];
    for body in bodies() {
        for handle in &handles {
            for deadline in deadlines {
                let wire = WireTerminalEnvelope {
                    handle: handle.clone(),
                    effective_deadline: deadline,
                    ..envelope(WIRE_VERSION.0, body.clone())
                };
                let t = proto::wire_terminal_envelope_to_proto(&wire);
                let folded = consume_proto_terminal(&t);
                assert_eq!(folded, composed(&t));
                assert_eq!(folded, fold_terminal_envelope(wire));
                assert!(folded.is_ok());
            }
        }
    }
}

#[test]
fn proto_terminal_conversion_failures_route_through_the_mapping() {
    let clean_body = || {
        Some(terminal_envelope::Body::Clean(proto::TerminalStats {
            rows_returned: 1,
        }))
    };
    // N9: the version fault is ConsumerError::UnsupportedVersion, not InvalidPayload.
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        let t = proto_envelope(version, clean_body());
        assert_eq!(
            consume_proto_terminal(&t),
            Err(ConsumerError::UnsupportedVersion)
        );
        assert_eq!(composed(&t), Err(ConsumerError::UnsupportedVersion));
    }
    let invalid = |e| Err(ConsumerError::InvalidPayload(e));
    let mut bad_handle = proto_envelope(WIRE_VERSION.0, clean_body());
    bad_handle.handle = Some(proto::QueryHandle {
        value: "not-a-handle".to_owned(),
    });
    let faults = [
        (
            proto_envelope(WIRE_VERSION.0, None),
            invalid(WireError::InvalidEnvelope),
        ),
        (
            proto_envelope(
                WIRE_VERSION.0,
                Some(terminal_envelope::Body::Reason(proto::TerminalReasonBody {
                    reason: proto::TerminalReason::Deadline as i32,
                    stats: None,
                })),
            ),
            invalid(WireError::InvalidEnvelope),
        ),
        (
            proto_envelope(
                WIRE_VERSION.0,
                Some(terminal_envelope::Body::Reason(proto::TerminalReasonBody {
                    reason: 0,
                    stats: Some(proto::TerminalStats { rows_returned: 0 }),
                })),
            ),
            invalid(WireError::UnknownEnum),
        ),
        (
            proto_envelope(
                WIRE_VERSION.0,
                Some(terminal_envelope::Body::Reason(proto::TerminalReasonBody {
                    reason: 6,
                    stats: Some(proto::TerminalStats { rows_returned: 0 }),
                })),
            ),
            invalid(WireError::UnknownEnum),
        ),
        (
            proto_envelope(
                WIRE_VERSION.0,
                Some(terminal_envelope::Body::Error(proto::TerminalError {
                    code: 0,
                    message: String::new(),
                })),
            ),
            invalid(WireError::UnknownEnum),
        ),
        (
            proto_envelope(
                WIRE_VERSION.0,
                Some(terminal_envelope::Body::Error(proto::TerminalError {
                    code: 43,
                    message: String::new(),
                })),
            ),
            invalid(WireError::UnknownEnum),
        ),
        (bad_handle, invalid(WireError::InvalidQueryHandle)),
        (
            proto_envelope(
                WIRE_VERSION.0,
                Some(terminal_envelope::Body::Error(proto::TerminalError {
                    code: i32::from(proto::wire_error_code_to_proto(
                        WireErrorCode::DeadlineExceeded,
                    )),
                    message: "not the canonical public message".to_owned(),
                })),
            ),
            Err(ConsumerError::NonCanonicalFailureMessage {
                code: WireErrorCode::DeadlineExceeded,
            }),
        ),
    ];
    for (t, expected) in faults {
        assert_eq!(consume_proto_terminal(&t), expected);
        assert_eq!(composed(&t), expected);
    }
    // The version is converted first, so it outranks every other fault.
    assert_eq!(
        consume_proto_terminal(&proto_envelope(WIRE_VERSION.0 + 1, None)),
        Err(ConsumerError::UnsupportedVersion)
    );
}
