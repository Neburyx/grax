//! Phase 6 Slice 6, sub-slice 6a, Pass P2 (Stories 3-4): `render_plan_table`/`render_plan_json`/
//! `render_plan_ndjson` over hand-built `WirePlanDocument` fixtures -- no `Database`/engine/dispatch
//! involvement, mirroring `presentation_lifetime.rs`'s own storage-free `DdlPresentation`/
//! `Committed` test convention (a plan document, like a DDL registration, carries no entity cells).

#![forbid(unsafe_code)]

use grax_cli::{render_plan_json, render_plan_ndjson, render_plan_table};
use grax_wire::{WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile};

fn leaf(id: u64, name: &str) -> WirePlanNode {
    WirePlanNode {
        id,
        name: name.to_string(),
        args: Vec::new(),
        children: Vec::new(),
        profile: None,
    }
}

// ============================================================================================
// Story 3 -- render_plan_table (AC3)
// ============================================================================================

#[test]
fn single_unprofiled_leaf_renders_bare_header() {
    let plan = WirePlanDocument {
        segments: vec![leaf(0, "Root")],
    };
    assert_eq!(render_plan_table(&plan), "Root[0]");
}

#[test]
fn ordered_arguments_render_in_original_order_not_sorted() {
    let node = WirePlanNode {
        args: vec![
            WirePlanArg {
                name: "z_last".to_string(),
                value: "1".to_string(),
            },
            WirePlanArg {
                name: "a_first".to_string(),
                value: "2".to_string(),
            },
        ],
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    assert_eq!(render_plan_table(&plan), "Root[0](z_last=1, a_first=2)");
}

#[test]
fn profiled_node_shows_rows_work_and_coarse_time() {
    let node = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 3,
            work: 5,
            time_coarse: "1500000".to_string(),
        }),
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    assert_eq!(render_plan_table(&plan), "Root[0] rows=3 work=5 time=1.5ms");
}

/// `time_coarse` is validated as canonical decimal `u128` nanoseconds (`Duration::as_nanos()`'s own
/// return type), not `u64` -- `crates/grax-wire/tests/phase5_wire.rs` proves `2^64 + 1`
/// ("18446744073709551617") round-trips as a valid wire value. `Duration::from_nanos` only accepts
/// `u64`, so this must not panic or silently truncate on a value beyond it.
#[test]
fn profiled_node_with_a_time_coarse_beyond_u64_nanos_does_not_panic() {
    let node = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 1,
            work: 1,
            time_coarse: "18446744073709551617".to_string(),
        }),
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    assert_eq!(
        render_plan_table(&plan),
        "Root[0] rows=1 work=1 time=18446744073709551617ns"
    );
}

#[test]
fn zero_metrics_render_as_real_zero_not_omitted() {
    let node = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 0,
            work: 0,
            time_coarse: "0".to_string(),
        }),
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    let rendered = render_plan_table(&plan);
    assert!(
        rendered.contains("rows=0 work=0"),
        "zero counters must render, not be omitted: {rendered:?}"
    );
}

#[test]
fn multi_segment_documents_are_numbered_in_order() {
    let plan = WirePlanDocument {
        segments: vec![leaf(0, "First"), leaf(1, "Second")],
    };
    assert_eq!(
        render_plan_table(&plan),
        "Segment 0:\nFirst[0]\nSegment 1:\nSecond[1]"
    );
}

#[test]
fn single_segment_document_gets_no_segment_header() {
    let plan = WirePlanDocument {
        segments: vec![leaf(0, "Only")],
    };
    assert!(
        !render_plan_table(&plan).contains("Segment"),
        "a single segment must not be numbered"
    );
}

#[test]
fn nested_children_render_at_increasing_indent_in_original_order_never_flattened_or_reordered() {
    // Deliberately reverse-alphabetical names and non-ascending ids across siblings, so neither a
    // "sort by name" nor a "sort by id" bug would coincidentally reproduce the expected output --
    // `Zeta` (id 50) must render before `Beta` (id 2) because it comes first in the `Vec`, not
    // because of its name or id.
    let grandchild = leaf(99, "Alpha");
    let zeta = WirePlanNode {
        children: vec![grandchild],
        ..leaf(50, "Zeta")
    };
    let beta = leaf(2, "Beta");
    let root = WirePlanNode {
        children: vec![zeta, beta],
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![root],
    };
    assert_eq!(
        render_plan_table(&plan),
        "Root[0]\n  Zeta[50]\n    Alpha[99]\n  Beta[2]",
        "Zeta must precede Beta (original Vec order, not sorted by name or id), and Alpha must \
         nest under Zeta (not flattened to Root's own depth)"
    );
}

#[test]
fn profiled_and_unprofiled_siblings_are_distinguished_per_node() {
    let profiled = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 1,
            work: 1,
            time_coarse: "1".to_string(),
        }),
        ..leaf(1, "Profiled")
    };
    let unprofiled = leaf(2, "Unprofiled");
    let root = WirePlanNode {
        children: vec![profiled, unprofiled],
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![root],
    };
    let rendered = render_plan_table(&plan);
    let lines: Vec<&str> = rendered.lines().collect();
    let profiled_line = lines
        .iter()
        .find(|l| l.contains("Profiled["))
        .expect("Profiled line present");
    let unprofiled_line = lines
        .iter()
        .find(|l| l.contains("Unprofiled["))
        .expect("Unprofiled line present");
    for marker in ["rows=", "work=", "time="] {
        assert!(profiled_line.contains(marker), "{profiled_line:?}");
        assert!(!unprofiled_line.contains(marker), "{unprofiled_line:?}");
    }
}

#[test]
fn empty_segments_document_renders_as_empty_string() {
    let plan = WirePlanDocument {
        segments: Vec::new(),
    };
    assert_eq!(render_plan_table(&plan), "");
}

#[test]
fn childless_node_renders_only_its_own_line() {
    let plan = WirePlanDocument {
        segments: vec![leaf(0, "Lonely")],
    };
    let rendered = render_plan_table(&plan);
    assert_eq!(rendered.lines().count(), 1);
    assert_eq!(rendered, "Lonely[0]");
}

// ============================================================================================
// Story 4 -- render_plan_json / render_plan_ndjson (AC7)
// ============================================================================================

fn mixed_fixture() -> WirePlanDocument {
    let grandchild = leaf(2, "Grandchild");
    let profiled_child = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 7,
            work: 9,
            time_coarse: "42".to_string(),
        }),
        args: vec![WirePlanArg {
            name: "k".to_string(),
            value: "v".to_string(),
        }],
        children: vec![grandchild],
        ..leaf(1, "ChildA")
    };
    let root = WirePlanNode {
        children: vec![profiled_child, leaf(3, "ChildB")],
        ..leaf(0, "Root")
    };
    WirePlanDocument {
        segments: vec![root, leaf(4, "SecondSegmentRoot")],
    }
}

#[test]
fn json_round_trips_the_full_structure_exactly() {
    let plan = mixed_fixture();
    let rendered = render_plan_json(&plan).unwrap();
    let decoded: grax_wire::WireResponse = grax_wire::from_json(&rendered).unwrap();
    match decoded.body {
        grax_wire::WireResponseBody::Plan { plan: decoded_plan } => {
            assert_eq!(
                decoded_plan, plan,
                "the plan must round-trip structurally exactly"
            );
        }
        other => panic!("expected WireResponseBody::Plan, got {other:?}"),
    }
}

#[test]
fn ndjson_is_byte_identical_to_json_for_a_plan() {
    let plan = mixed_fixture();
    assert_eq!(
        render_plan_ndjson(&plan).unwrap(),
        render_plan_json(&plan).unwrap(),
        "a plan has no rows to stream, so NDJSON must render the identical single-line document"
    );
}

#[test]
fn json_round_trips_the_empty_segments_edge_case() {
    let plan = WirePlanDocument {
        segments: Vec::new(),
    };
    let rendered = render_plan_json(&plan).unwrap();
    let decoded: grax_wire::WireResponse = grax_wire::from_json(&rendered).unwrap();
    match decoded.body {
        grax_wire::WireResponseBody::Plan { plan: decoded_plan } => {
            assert_eq!(decoded_plan.segments.len(), 0);
        }
        other => panic!("expected WireResponseBody::Plan, got {other:?}"),
    }
}

// ============================================================================================
// Phase 6 Slice 6, sub-slice 6c, Story 3 (AC1): render_plan_table_timed's own optional summary line
// ============================================================================================

#[test]
fn summary_off_produces_the_existing_bare_tree_unchanged() {
    let node = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 3,
            work: 5,
            time_coarse: "1500000".to_string(),
        }),
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    assert_eq!(
        grax_cli::render_plan_table_timed(&plan, None),
        render_plan_table(&plan),
        "None must reproduce render_plan_table's own exact output byte-for-byte -- the same code \
         path, not two independently-maintained implementations"
    );
}

#[test]
fn planning_summary_appends_the_labeled_line_after_the_tree() {
    let plan = WirePlanDocument {
        segments: vec![leaf(0, "Root")],
    };
    let summary = grax_cli::PlanSummary {
        kind: grax_cli::PlanSummaryKind::Planning,
        elapsed: std::time::Duration::from_millis(2),
    };
    assert_eq!(
        grax_cli::render_plan_table_timed(&plan, Some(summary)),
        "Root[0]\nPlanning elapsed: 2ms"
    );
}

#[test]
fn profile_summary_appends_the_labeled_line_after_the_tree_and_per_node_metrics_stay_visible() {
    let node = WirePlanNode {
        profile: Some(WirePlanProfile {
            rows: 3,
            work: 5,
            time_coarse: "1500000".to_string(),
        }),
        ..leaf(0, "Root")
    };
    let plan = WirePlanDocument {
        segments: vec![node],
    };
    let summary = grax_cli::PlanSummary {
        kind: grax_cli::PlanSummaryKind::Profile,
        elapsed: std::time::Duration::from_millis(9),
    };
    let rendered = grax_cli::render_plan_table_timed(&plan, Some(summary));
    assert_eq!(
        rendered,
        "Root[0] rows=3 work=5 time=1.5ms\nPROFILE elapsed: 9ms"
    );
    for marker in ["rows=", "work=", "time="] {
        assert!(
            rendered.contains(marker),
            "every per-node metric must remain visible alongside the overall summary, got: \
             {rendered:?}"
        );
    }
}

#[test]
fn empty_segments_document_with_a_summary_renders_only_the_summary_line_no_leading_blank_line() {
    let plan = WirePlanDocument {
        segments: Vec::new(),
    };
    let planning = grax_cli::PlanSummary {
        kind: grax_cli::PlanSummaryKind::Planning,
        elapsed: std::time::Duration::from_millis(3),
    };
    assert_eq!(
        grax_cli::render_plan_table_timed(&plan, Some(planning)),
        "Planning elapsed: 3ms",
        "an empty forest with a summary must render ONLY the summary line, never a leading blank \
         line"
    );

    let profile = grax_cli::PlanSummary {
        kind: grax_cli::PlanSummaryKind::Profile,
        elapsed: std::time::Duration::from_millis(4),
    };
    assert_eq!(
        grax_cli::render_plan_table_timed(&plan, Some(profile)),
        "PROFILE elapsed: 4ms"
    );
}
