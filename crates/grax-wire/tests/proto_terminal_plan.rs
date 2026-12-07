//! Criterion 2d (division `plan/restore/stories/W4-division.md` W4-6): the terminal, plan and body
//! conversions of `grax_wire::proto`, with the version rule (U-49), the required oneof and
//! sub-message (U-45), `Rows` → `WriteResult` (U-46) and the wildcard-free `TerminalReason` helper
//! (p2 review finding 1).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use grax_wire::proto::{self, row_batch, terminal_envelope, ErrorCode, TerminalReason};
use grax_wire::{
    WireCell, WireEffectiveDeadline, WireError, WireErrorCode, WireIndexJobState, WirePlanArg,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle, WireResponseBody, WireStats,
    WireTerminalBody, WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion,
    MAX_NESTING_DEPTH, WIRE_VERSION,
};
use prost::Message;

const HANDLE: &str = "AAECAwQFBgcICQoLDA0ODw";

const REASONS: [(WireTerminalReason, TerminalReason); 5] = [
    (WireTerminalReason::Deadline, TerminalReason::Deadline),
    (WireTerminalReason::Cancelled, TerminalReason::Cancelled),
    (WireTerminalReason::Disconnect, TerminalReason::Disconnect),
    (
        WireTerminalReason::AdministrativeTermination,
        TerminalReason::AdministrativeTermination,
    ),
    (
        WireTerminalReason::CommitCritical,
        TerminalReason::CommitCritical,
    ),
];

fn handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes(std::array::from_fn(|i| i as u8))
}

fn stats(rows_returned: u64) -> WireTerminalStats {
    WireTerminalStats { rows_returned }
}

fn bodies() -> Vec<WireTerminalBody> {
    let mut bodies = vec![
        WireTerminalBody::Clean { stats: stats(3) },
        WireTerminalBody::Error {
            code: WireErrorCode::InternalError,
            message: "An internal error occurred.".to_owned(),
        },
        WireTerminalBody::Error {
            code: WireErrorCode::SchedulerStopped,
            message: String::new(),
        },
    ];
    for (reason, _) in REASONS {
        bodies.push(WireTerminalBody::Reason {
            reason,
            stats: stats(u64::MAX),
        });
    }
    bodies
}

fn envelope(
    handle: Option<WireQueryHandle>,
    effective_deadline: Option<WireEffectiveDeadline>,
    body: WireTerminalBody,
) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle,
        effective_deadline,
        body,
    }
}

fn clean_proto() -> proto::TerminalEnvelope {
    proto::wire_terminal_envelope_to_proto(&envelope(
        None,
        None,
        WireTerminalBody::Clean { stats: stats(1) },
    ))
}

/// Through bytes, as a client receives it.
fn through_bytes<M: Message + Default>(message: &M) -> M {
    M::decode(message.encode_to_vec().as_slice()).expect("decode own encoding")
}

/// A single-path plan whose deepest node is at `depth`.
fn plan_chain(depth: usize) -> proto::PlanDocument {
    let mut node = proto::PlanNode {
        id: depth as u64,
        name: "Leaf".to_owned(),
        ..Default::default()
    };
    for id in (0..depth).rev() {
        node = proto::PlanNode {
            id: id as u64,
            name: "Inner".to_owned(),
            children: vec![node],
            ..Default::default()
        };
    }
    proto::PlanDocument {
        segments: vec![node],
    }
}

fn plan_body(plan: &WirePlanDocument) -> proto::PlanDocument {
    match proto::wire_body_to_terminal_row_batch(&WireResponseBody::Plan { plan: plan.clone() })
        .body
    {
        Some(row_batch::Body::Plan(plan)) => plan,
        other => panic!("expected a Plan arm, got {other:?}"),
    }
}

#[test]
fn terminal_bodies_and_reasons_round_trip_through_bytes() {
    let deadline = WireEffectiveDeadline {
        timeout_ms: 30_000,
        clamped: true,
    };
    for body in bodies() {
        for handle in [None, Some(handle())] {
            for effective_deadline in [None, Some(deadline)] {
                let wire = envelope(handle.clone(), effective_deadline, body.clone());
                // grpc.rs:423.
                let encoded = proto::wire_terminal_envelope_to_proto(&wire);
                // src/phase5_gate.rs:3296-3297.
                assert_eq!(
                    proto::proto_to_terminal_envelope(&through_bytes(&encoded)),
                    Ok(wire),
                    "{body:?}"
                );
            }
        }
    }
    for (wire, reason) in REASONS {
        let encoded = proto::wire_terminal_envelope_to_proto(&envelope(
            None,
            None,
            WireTerminalBody::Reason {
                reason: wire,
                stats: stats(0),
            },
        ));
        let Some(terminal_envelope::Body::Reason(body)) = encoded.body else {
            panic!("a Reason arm");
        };
        assert_eq!(body.reason, reason as i32, "{wire:?}");
        assert_eq!(body.stats, Some(proto::TerminalStats { rows_returned: 0 }));
    }
}

#[test]
fn terminal_is_stamped_and_the_version_is_checked_first() {
    let mut stale = envelope(None, None, WireTerminalBody::Clean { stats: stats(0) });
    stale.format_version = WireVersion(1);
    let encoded = proto::wire_terminal_envelope_to_proto(&stale);
    assert_eq!(encoded.format_version, WIRE_VERSION.0);
    assert_eq!(
        proto::proto_to_terminal_envelope(&encoded).map(|e| e.format_version),
        Ok(WireVersion::CURRENT)
    );
    for version in [0, 1, 3, u32::MAX] {
        // The version wins over a missing body and a non-canonical handle.
        let bad = proto::TerminalEnvelope {
            format_version: version,
            handle: Some(proto::QueryHandle {
                value: String::new(),
            }),
            effective_deadline: None,
            body: None,
        };
        assert_eq!(
            proto::proto_to_terminal_envelope(&bad),
            Err(WireError::UnsupportedVersion),
            "{version}"
        );
    }
}

#[test]
fn terminal_rejects_missing_members_and_unknown_enums() {
    let mut no_body = clean_proto();
    no_body.body = None;
    assert_eq!(
        proto::proto_to_terminal_envelope(&no_body),
        Err(WireError::InvalidEnvelope)
    );

    let reason = |reason: i32, stats: Option<proto::TerminalStats>| {
        let mut terminal = clean_proto();
        terminal.body = Some(terminal_envelope::Body::Reason(proto::TerminalReasonBody {
            reason,
            stats,
        }));
        proto::proto_to_terminal_envelope(&terminal)
    };
    let some_stats = Some(proto::TerminalStats { rows_returned: 1 });
    assert_eq!(
        reason(TerminalReason::Deadline as i32, None),
        Err(WireError::InvalidEnvelope)
    );
    for raw in [
        TerminalReason::Unspecified as i32,
        6,
        -1,
        i32::MIN,
        i32::MAX,
    ] {
        assert_eq!(
            reason(raw, some_stats.clone()),
            Err(WireError::UnknownEnum),
            "{raw}"
        );
        // The reason is checked before `stats` is required.
        assert_eq!(reason(raw, None), Err(WireError::UnknownEnum), "{raw}");
    }

    for raw in [ErrorCode::Unspecified as i32, 40, -1] {
        let mut terminal = clean_proto();
        terminal.body = Some(terminal_envelope::Body::Error(proto::TerminalError {
            code: raw,
            message: String::new(),
        }));
        assert_eq!(
            proto::proto_to_terminal_envelope(&terminal),
            Err(WireError::UnknownEnum),
            "{raw}"
        );
    }
}

#[test]
fn terminal_handle_is_optional_but_canonical_when_present() {
    // Absent is `None`: the logical handle is optional (JSON `"handle":null`).
    assert_eq!(
        proto::proto_to_terminal_envelope(&clean_proto()).map(|e| e.handle),
        Ok(None)
    );
    let a21 = "A".repeat(21);
    for value in [
        String::new(),
        a21.clone(),
        format!("{HANDLE}=="),
        format!("{a21}B"),
    ] {
        let mut terminal = clean_proto();
        terminal.handle = Some(proto::QueryHandle {
            value: value.clone(),
        });
        assert_eq!(
            proto::proto_to_terminal_envelope(&terminal),
            Err(WireError::InvalidQueryHandle),
            "{value:?}"
        );
    }
}

#[test]
fn grpc_complete_row_batch_literal_decodes_to_clean() {
    let deadline = WireEffectiveDeadline {
        timeout_ms: 100,
        clamped: false,
    };
    let effective_deadline = Some(deadline);
    // grpc.rs:393-413 (`complete_row_batch`).
    let batch = proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(row_batch::Body::Terminal(proto::TerminalEnvelope {
            format_version: WIRE_VERSION.0,
            handle: Some(proto::wire_query_handle_to_proto(&handle())),
            effective_deadline: effective_deadline
                .as_ref()
                .map(proto::wire_effective_deadline_to_proto),
            body: Some(terminal_envelope::Body::Clean(proto::TerminalStats {
                rows_returned: 4,
            })),
        })),
    };
    let Some(row_batch::Body::Terminal(terminal)) = through_bytes(&batch).body else {
        panic!("a terminal batch");
    };
    assert_eq!(
        proto::proto_to_terminal_envelope(&terminal),
        Ok(envelope(
            Some(handle()),
            Some(deadline),
            WireTerminalBody::Clean { stats: stats(4) }
        ))
    );
}

/// The arms of the `match` in `src/proto.rs`'s function `name`, as `(pattern, is a plain path)`.
/// A copy of `tests/proto_scalars.rs`'s helper (each test binary is its own crate).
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
fn terminal_reason_and_job_state_helpers_are_wildcard_free() {
    for (name, scrutinee, arms) in [
        ("wire_terminal_reason_to_proto", "WireTerminalReason", 5),
        ("proto_terminal_reason_to_wire", "TerminalReason", 6),
        ("wire_job_state_to_proto", "WireIndexJobState", 6),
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
fn plan_golden_round_trips_with_args_in_order() {
    // tests/phase5_gate.rs:8419-8446.
    let golden = WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 7,
            name: "Root".to_owned(),
            args: vec![
                WirePlanArg {
                    name: "second".to_owned(),
                    value: "2".to_owned(),
                },
                WirePlanArg {
                    name: "first".to_owned(),
                    value: "1".to_owned(),
                },
            ],
            children: vec![WirePlanNode {
                id: 8,
                name: "Child".to_owned(),
                args: vec![],
                children: vec![],
                profile: None,
            }],
            profile: Some(WirePlanProfile {
                rows: 3,
                work: 5,
                time_coarse: "12000000345".to_owned(),
            }),
        }],
    };
    let encoded = plan_body(&golden);
    let names: Vec<_> = encoded.segments[0]
        .args
        .iter()
        .map(|arg| arg.name.as_str())
        .collect();
    assert_eq!(names, ["second", "first"], "args keep their order");
    assert_eq!(encoded.segments[0].children[0].profile, None);
    // tests/phase5_gate.rs:5668-5672.
    let decoded = proto::plan_document_to_wire(&through_bytes(&encoded)).expect("plan converts");
    assert_eq!(decoded, golden);
    assert_eq!(decoded.segments[0].children[0].profile, None);
}

#[test]
fn plan_depth_64_is_accepted_and_65_rejected() {
    let deepest = plan_chain(MAX_NESTING_DEPTH);
    // 64 plan levels decode under prost's 100-level recursion limit.
    let decoded = proto::plan_document_to_wire(&through_bytes(&deepest)).expect("depth 64");
    let mut node = &decoded.segments[0];
    let mut depth = 0;
    while let Some(child) = node.children.first() {
        node = child;
        depth += 1;
    }
    assert_eq!(depth, MAX_NESTING_DEPTH);
    assert_eq!(decoded.validate(), Ok(()));

    assert_eq!(
        proto::plan_document_to_wire(&plan_chain(MAX_NESTING_DEPTH + 1)),
        Err(WireError::NestingTooDeep)
    );
}

#[test]
fn plan_time_coarse_must_be_canonical() {
    let with_time = |time_coarse: &str| {
        let mut plan = plan_chain(1);
        plan.segments[0].children[0].profile = Some(proto::PlanProfile {
            rows: 1,
            work: 2,
            time_coarse: time_coarse.to_owned(),
        });
        proto::plan_document_to_wire(&plan)
    };
    for canonical in ["0".to_owned(), "17000".to_owned(), u128::MAX.to_string()] {
        let decoded = with_time(&canonical).expect("canonical");
        let profile = decoded.segments[0].children[0].profile.as_ref();
        assert_eq!(
            profile.map(|p| p.time_coarse.as_str()),
            Some(canonical.as_str())
        );
    }
    let overflow = "340282366920938463463374607431768211456";
    for bad in ["", "+1", "01", "00", "-1", "1.0", " 1", "1e3", overflow] {
        // The text is fixed and never echoes the input (U-14 (k)).
        assert_eq!(
            with_time(bad),
            Err(WireError::Codec(
                "time_coarse is not a canonical u128 decimal string".to_owned()
            )),
            "{bad:?}"
        );
    }
}

#[test]
fn body_variants_map_to_their_terminal_arms() {
    // grpc.rs:428-431.
    let committed = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed);
    assert_eq!(
        committed,
        proto::RowBatch {
            format_version: WIRE_VERSION.0,
            handle: None,
            body: Some(row_batch::Body::Committed(proto::Committed {})),
        }
    );

    let states = [
        WireIndexJobState::Building,
        WireIndexJobState::Online,
        WireIndexJobState::Failed,
        WireIndexJobState::Cancelled,
        WireIndexJobState::Dropping,
        WireIndexJobState::Removed,
    ];
    for state in states {
        let batch = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: u32::MAX,
            state,
        });
        assert_eq!(
            (batch.format_version, &batch.handle),
            (WIRE_VERSION.0, &None)
        );
        let Some(row_batch::Body::DdlResult(ddl)) = through_bytes(&batch).body else {
            panic!("a DdlResult arm");
        };
        assert_eq!((ddl.job_id, ddl.index_id, ddl.generation), (1, 2, u32::MAX));
        // tests/phase5_gate.rs:5989-5994.
        let decoded = proto::IndexJobState::try_from(ddl.state).expect("known job state");
        assert_eq!(proto::proto_job_state_to_wire(decoded), Ok(state));
    }

    let plan = WirePlanDocument { segments: vec![] };
    let batch = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Plan { plan });
    assert_eq!(
        (batch.format_version, &batch.handle),
        (WIRE_VERSION.0, &None)
    );
    assert_eq!(
        batch.body,
        Some(row_batch::Body::Plan(proto::PlanDocument {
            segments: vec![]
        }))
    );
}

#[test]
fn rows_and_write_become_write_result_with_the_held_rows_returned() {
    let rows = vec![
        vec![
            WireCell::Int(i64::MIN),
            WireCell::Map(BTreeMap::from([
                ("b".to_owned(), WireCell::Null),
                ("a".to_owned(), WireCell::Bytes(vec![0xff])),
            ])),
        ],
        vec![WireCell::Str("x".to_owned()), WireCell::Float(-0.0)],
    ];
    let columns = vec!["n".to_owned(), "m".to_owned()];
    // 7 ≠ rows.len(): the held count is copied, never recounted (U-46, ruling Q3).
    let stats = WireStats { rows_returned: 7 };
    let bodies = [
        WireResponseBody::Rows {
            columns: columns.clone(),
            rows: rows.clone(),
            stats,
        },
        WireResponseBody::Write {
            columns: columns.clone(),
            rows: rows.clone(),
            stats,
        },
    ];
    for body in bodies {
        let batch = through_bytes(&proto::wire_body_to_terminal_row_batch(&body));
        assert_eq!(
            (batch.format_version, &batch.handle),
            (WIRE_VERSION.0, &None)
        );
        let Some(row_batch::Body::WriteResult(result)) = batch.body else {
            panic!("a WriteResult arm for {body:?}");
        };
        assert_eq!(result.columns, columns);
        assert_eq!(result.rows_returned, 7);
        let decoded: Vec<Vec<WireCell>> = result
            .rows
            .iter()
            .map(|row| proto::row_to_wire_cells(row).expect("cells"))
            .collect();
        assert_eq!(decoded.len(), rows.len());
        for (got, want) in decoded.iter().flatten().zip(rows.iter().flatten()) {
            match (got, want) {
                (WireCell::Float(a), WireCell::Float(b)) => assert_eq!(a.to_bits(), b.to_bits()),
                _ => assert_eq!(got, want),
            }
        }
    }
}
