//! Every consumer call shape of the V1 surface, as
//! `grax-query`, `grax`, `grax-server` and `grax-cli` use it.
//!
//! Each block cites the consumer line it mirrors (`grax-query/src/` unless the path says otherwise).
//! A missing member, field, variant, derive or signature is a compile error here, before the
//! consumers themselves can build. Behaviour is proven by the p1–p5 tests; the assertions here only
//! keep each shape exercised. `every_root_export_is_mirrored` keeps a new public root item from
//! landing without a mirror.
//!
//! `grax_index::IndexError` is out of reach (J-5 forbids the dependency), so `IndexStandIn` stands
//! in for it and only the arm results of `index_error_to_traverse` are mirrored.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::path::PathBuf;
use std::time::Duration;

use grax_core::cmp::{self, Trilean};
use grax_core::{
    CancellationToken, Deadline, EdgeId, ErrorCode, MemoryGovernor, MemoryOwner, NodeId,
    ResourceLimit, ResultCell, Value,
};
use grax_storage::StorageError;
use grax_topology::TopologyError;
use grax_traverse::{
    cell_size, check_control, map_write_error, value_limit, Caps, CellRef, CollectProfile,
    EvalCell, ExecCtx, Frame, NoProfile, OpId, Operator, Predicate, Predicate as KeepFn,
    ProfileSink, ProjectFn, ResultRow, ScopeMark, SingleRow, Timed, TraverseError, View,
};

/// The 17 V1 root names: the crate root's public surface before the V2 additions.
const V1_ITEMS: [&str; 17] = [
    "TraverseError",
    "map_write_error",
    "Caps",
    "EvalCell",
    "Frame",
    "OpId",
    "ResultRow",
    "Predicate",
    "ProjectFn",
    "ExecCtx",
    "Operator",
    "ProfileSink",
    "NoProfile",
    "CollectProfile",
    "Timed",
    "ScopeMark",
    "SingleRow",
];

/// The twelve V2 root names.
const V2_ITEMS: [&str; 12] = [
    "AllNodesScan",
    "NodesByIds",
    "LabelScan",
    "Filter",
    "Project",
    "Skip",
    "Limit",
    "preflight_rows_extra_bytes_product",
    "hydrate_reserved_rows_product",
    "MaterializeResults",
    "Eager",
    "Distinct",
];

/// The V3 names root-exported so far.
const V3_ITEMS: [&str; 6] = [
    "Expand",
    "ExpandInto",
    "IntoTarget",
    "BoundSet",
    "VarLengthExpand",
    "VarTarget",
];

/// The V3b name: the one root name no consumer imports, reached through
/// `Plan::shortest_path` (the V7 audit).
const V3B_ITEMS: [&str; 1] = ["ShortestPath"];

/// The V4 names landed so far.
const V4_ITEMS: [&str; 7] = [
    "AggKind",
    "aggregate_over",
    "Aggregate",
    "AggColumn",
    "GroupColumn",
    "Sort",
    "SortColumn",
];

const V5A_ITEMS: [&str; 2] = ["ApplySeek", "AppliedSeekFn"];

const V5B_ITEMS: [&str; 4] = ["ApplyUnwind", "UnwindSource", "UnwindExpr", "ItemFn"];

const V6A_ITEMS: [&str; 3] = ["Create", "CreateEdgeSpec", "CreateNodeSpec"];

const V6B_ITEMS: [&str; 5] = [
    "SetItemSpec",
    "SetProp",
    "Remove",
    "RemoveItemSpec",
    "Delete",
];

const V7_ITEMS: [&str; 2] = ["Plan", "PlanTopology"];

const V8_ITEMS: [&str; 2] = ["AfterWrites", "WriteClause"];

const V9_ITEMS: [&str; 3] = ["IndexSeek", "SeekCandidates", "SeekOpenFn"];

const STORED_COUNT_ITEMS: [&str; 2] = ["StoredCount", "TotalFn"];

const CONTROL_ITEMS: [&str; 1] = ["check_control"];

/// Folding an aggregation in parts.
const PART_ITEMS: [&str; 3] = ["Folded", "Parts", "LabelRangeScan"];

/// What a value takes in memory, and what a built one may.
const SIZE_ITEMS: [&str; 2] = ["cell_size", "value_limit"];

/// A value read where it is held, and what admits an item of a written list.
const VIEW_ITEMS: [&str; 5] = ["CellRef", "View", "ListItem", "Admit", "Admitted"];

/// The lookup of nodes by id.
const ID_SEEK_ITEMS: [&str; 3] = ["NodeByIdSeek", "IdCondition", "node_id_equal_to"];

/// The root's test-only names, each under `CONTROL_GATE`.
const GATED_ITEMS: [&str; 2] = ["control_test", "cursor_liveness"];

/// The gated names a consumer imports (`phase6b_slice4d.rs:20`); `cursor_liveness` has none.
const GATED_CONSUMER_ITEMS: [&str; 1] = ["control_test"];

/// The `control_test` members a consumer calls (`phase6b_slice4d.rs:897`, `:1042`, `:1508-1512`,
/// `:1730`, `:1787-1800`), each used by a mirror under `MIRROR_GATE`.
const GATED_CONSUMER_MEMBERS: [&str; 5] = [
    "ResetGuard",
    "on_mutation",
    "set_create_failure_after_successes",
    "set_deadline_forced",
    "set_on_mutation",
];

/// `source_inventory.rs`'s `CURSOR_GATE` tokens, without whitespace.
const CONTROL_GATE: &str = "any(test,feature=\"control-test\")";

/// A mirror's gate: an integration test never sees the library's `cfg(test)`.
const MIRROR_GATE: &str = "feature=\"control-test\"";

// ---- ExecError replica (`execute.rs:140-184`) ----------------------------------------------

/// The consumer's `ExecError`, cut to the `Traverse` arm and one non-source arm. `thiserror` is a
/// normal dependency of this crate, so the replica derives exactly as the consumer does.
#[derive(Debug, thiserror::Error)]
enum ExecError {
    /// `execute.rs:150-151`.
    #[error("unsupported in this slice: {0}")]
    Unsupported(&'static str),
    /// `execute.rs:163-164`.
    #[error(transparent)]
    Traverse(#[from] TraverseError),
}

impl ExecError {
    /// `execute.rs:174-184`: exhaustive, and the typed-source arm delegates in const context.
    const fn code(&self) -> ErrorCode {
        match self {
            ExecError::Unsupported(_) => ErrorCode::UnsupportedStatement,
            ExecError::Traverse(source) => source.code(),
        }
    }
}

/// `execute.rs:174-184`: the delegation compiles in a const item, so `TraverseError::code` is
/// `const`.
const CANCELLED_CODE: ErrorCode = ExecError::Traverse(TraverseError::Cancelled).code();

/// Stand-in for `grax_index::IndexError` (round 1 N1): only its two arms' shapes.
#[derive(Debug)]
enum IndexStandIn {
    Storage(StorageError),
    Encoding,
}

/// `execute.rs:226-231`: the arm results are the consumer's exactly.
fn index_error_to_traverse(e: IndexStandIn) -> TraverseError {
    match e {
        IndexStandIn::Storage(s) => TraverseError::Storage(s),
        IndexStandIn::Encoding => TraverseError::Dangling("index"),
    }
}

// ---- TraverseError matches -----------------------------------------------------------------

/// `tests/phase6b_slice4b_resource_boundaries.rs:273-275`.
fn is_cap(err: &ExecError, which: &str) -> bool {
    matches!(err, ExecError::Traverse(TraverseError::Cap(c)) if *c == which)
}

fn busy(reason: &str) -> StorageError {
    StorageError::Busy {
        reason: reason.to_string(),
    }
}

/// `eval.rs` `walk_eq`: a list or a map is walked alike whether stored or computed.
#[test]
fn a_held_value_is_read_through_the_view() {
    let stored = Value::List(vec![Value::Int(1)]);
    let cell = CellRef::Value(&stored).to_cell();
    for source in [CellRef::Value(&stored), CellRef::Cell(&cell)] {
        assert_eq!(source.size(), cell_size(&cell));
        let View::List(items) = source.view() else {
            panic!("a list");
        };
        assert_eq!(items.len(), 1);
        assert!(matches!(items.get(0).view(), View::Scalar(Value::Int(1))));
    }
}

#[test]
fn cap_matches_take_the_consumer_shapes() {
    let rows = ExecError::Traverse(TraverseError::Cap("max_rows"));
    assert!(is_cap(&rows, "max_rows"));
    assert!(!is_cap(&rows, "max_unwind_list_len"));
    // `tests/phase4_exec.rs:360`, `tests/phase4_profile.rs:363`,
    // `grax/tests/phase6b_slice4b_commit_truth.rs:277`.
    assert!(matches!(
        rows,
        ExecError::Traverse(TraverseError::Cap("max_rows"))
    ));
    // `grax/src/unwind_rows.rs:57`: constructed; `grax/tests/phase6_facade_compatibility.rs:588-590`:
    // matched by literal.
    let unwind = ExecError::Traverse(TraverseError::Cap("max_unwind_list_len"));
    match unwind {
        ExecError::Traverse(TraverseError::Cap("max_unwind_list_len")) => {}
        other => panic!("{other:?}"),
    }
    assert!(!is_cap(&ExecError::Unsupported("x"), "max_rows"));
}

#[test]
fn payload_variants_match_by_field() {
    // `tests/phase5_error.rs:2355-2357` and `:2406-2414`.
    let too_large = ExecError::Traverse(TraverseError::WriteTooLarge("payload".to_string()));
    let has_edges = ExecError::Traverse(TraverseError::NodeHasEdges(NodeId(7)));
    match &too_large {
        ExecError::Traverse(TraverseError::WriteTooLarge(payload)) => {
            assert_eq!(payload, "payload")
        }
        other => panic!("{other:?}"),
    }
    match &has_edges {
        ExecError::Traverse(TraverseError::NodeHasEdges(node)) => assert_eq!(*node, NodeId(7)),
        other => panic!("{other:?}"),
    }
    // `tests/phase5_error.rs:2362-2367`: the nested topology hop goes through the real `From`.
    let nested = TopologyError::Storage(busy("held"));
    let traverse: TraverseError = TraverseError::Topology(nested);
    let exec: ExecError = traverse.into();
    assert!(matches!(
        &exec,
        ExecError::Traverse(TraverseError::Topology(TopologyError::Storage(
            StorageError::Busy { reason }
        ))) if reason == "held"
    ));
    assert!(exec.source().is_some());
    assert_eq!(exec.to_string(), exec_inner_text(&exec));
}

fn exec_inner_text(e: &ExecError) -> String {
    match e {
        ExecError::Traverse(source) => source.to_string(),
        ExecError::Unsupported(what) => format!("unsupported in this slice: {what}"),
    }
}

/// A governor refusal reaches `TraverseError::Resource` through `#[from]`.
fn reserve(governor: &MemoryGovernor, bytes: usize) -> Result<(), TraverseError> {
    let _reservation = governor.try_reserve(MemoryOwner::EagerFrontier, bytes)?;
    Ok(())
}

#[test]
fn resource_refusal_reads_the_owner() -> Result<(), String> {
    let governor = MemoryGovernor::new(8);
    let refused = reserve(&governor, 64).map_err(ExecError::from);
    // `tests/phase6c_slice1.rs:2285-2289`.
    let Err(ExecError::Traverse(TraverseError::Resource(limit))) = &refused else {
        return Err(format!("expected a Resource refusal, got {refused:?}"));
    };
    assert_eq!(limit.owner, MemoryOwner::EagerFrontier);
    let direct: TraverseError = ResourceLimit::clone(limit).into();
    assert!(matches!(direct, TraverseError::Resource(_)));
    Ok(())
}

#[test]
fn shape_variants_take_their_consumer_payloads() {
    let cases = [
        // `tests/phase4_write_set.rs:505`.
        (TraverseError::SlotNotEntity(2), "SlotNotEntity"),
        // `tests/phase4_write_delete.rs:317`.
        (TraverseError::NotAnEntity("an integer"), "NotAnEntity"),
        // `tests/phase5_statement.rs`, `dispatched_execution_failures_are_atomic_and_sanitized`.
        (
            TraverseError::NotAPropertyValue("an edge"),
            "NotAPropertyValue",
        ),
        // `tests/phase4_agg.rs:159`.
        (TraverseError::Arithmetic("sum"), "Arithmetic"),
    ];
    for (err, name) in cases {
        let matched = match err {
            TraverseError::SlotNotEntity(_) => "SlotNotEntity",
            TraverseError::NotAnEntity(_) => "NotAnEntity",
            TraverseError::NotAPropertyValue("an edge") => "NotAPropertyValue",
            TraverseError::Arithmetic(_) => "Arithmetic",
            _ => "other",
        };
        assert_eq!(matched, name);
    }
}

#[test]
fn codes_delegate_through_the_replica() {
    assert_eq!(CANCELLED_CODE, ErrorCode::Cancelled);
    // `grax-server/src/read_executor.rs:4626-4630`.
    let error = ExecError::from(TraverseError::Cancelled);
    match &error {
        ExecError::Traverse(source) => {
            assert_eq!(source.code(), ErrorCode::Cancelled);
            assert_eq!(error.code(), ErrorCode::Cancelled);
        }
        other => panic!("{other:?}"),
    }
    // `grax-cli/src/embedded_backend.rs:1582-1584`.
    assert!(matches!(error, ExecError::Traverse(_)));
    assert!(!matches!(
        ExecError::Unsupported("x"),
        ExecError::Traverse(_)
    ));
    assert_eq!(
        ExecError::Unsupported("x").code(),
        ErrorCode::UnsupportedStatement
    );
}

/// `execute.rs:3930-3933`: `map_write_error` as a `fn` path in `map_err`.
fn intern_label(outcome: Result<u32, StorageError>) -> Result<u32, TraverseError> {
    let id = outcome.map_err(map_write_error)?;
    Ok(id)
}

#[test]
fn map_write_error_is_a_fn_path_and_index_arms_map() {
    assert_eq!(intern_label(Ok(3)).ok(), Some(3));
    assert!(intern_label(Err(busy("w"))).is_err());
    assert!(matches!(
        index_error_to_traverse(IndexStandIn::Storage(busy("i"))),
        TraverseError::Storage(StorageError::Busy { .. })
    ));
    assert!(matches!(
        index_error_to_traverse(IndexStandIn::Encoding),
        TraverseError::Dangling("index")
    ));
}

// ---- control ------------------------------------------------------------------------------

/// `label_bitmap.rs`: the token and the deadline checked without a context.
#[test]
fn check_control_takes_the_signals_alone() {
    let cancel = CancellationToken::new();
    assert!(check_control(Some(&cancel), None).is_ok());
    cancel.cancel();
    assert!(matches!(
        check_control(Some(&cancel), None),
        Err(TraverseError::Cancelled)
    ));
}

// ---- sizes --------------------------------------------------------------------------------

/// `eval.rs` in `grax-query`: what a built value may take, and what one takes.
#[test]
fn value_sizes_are_measured_and_limited() {
    let text = EvalCell::Value(Value::Str("abcd".to_owned()));
    assert_eq!(cell_size(&text), 4);
    // A governor is only a count, so a large budget allocates nothing.
    for (budget, limit) in [
        (1 << 20, 4 << 20),
        (128 << 20, 8 << 20),
        (1 << 40, 64 << 20),
    ] {
        assert_eq!(value_limit(&MemoryGovernor::new(budget)), limit);
    }
}

// ---- Caps ----------------------------------------------------------------------------------

/// `physical.rs:1227-1233`: struct update from the default, through the full path.
fn unwind_caps(has_unwind: bool) -> grax_traverse::Caps {
    if has_unwind {
        grax_traverse::Caps {
            max_rows: 1_000,
            max_unwind_list_len: 1_000,
            ..grax_traverse::Caps::default()
        }
    } else {
        grax_traverse::Caps::default()
    }
}

#[test]
fn caps_take_the_consumer_shapes() {
    // `tests/phase4_exec.rs:351-355`: the full literal.
    let caps = Caps {
        max_rows: 2,
        max_unwind_list_len: u64::MAX,
        max_path_len: 64,
    };
    // `explain.rs:139-140`.
    let args = [
        caps.max_rows.to_string(),
        caps.max_unwind_list_len.to_string(),
    ];
    assert_eq!(args[0], "2");
    let unwind = unwind_caps(true);
    assert_eq!(unwind.max_path_len, Caps::default().max_path_len);
    assert_ne!(unwind, unwind_caps(false));
    // `grax/src/fluent.rs:120`.
    let frame = Frame::new(2, caps.max_path_len);
    // `execute.rs:2065-2067`: the path cap widens by the pattern's relationship count.
    let rel_count = 3;
    let max_path_edges = caps.max_path_len.saturating_add(rel_count);
    let wide = Frame::new(2, max_path_edges);
    assert!(matches!(
        (frame.get(1), wide.get(1)),
        (EvalCell::Empty, EvalCell::Empty)
    ));
}

// ---- EvalCell ------------------------------------------------------------------------------

/// `eval.rs:126`.
static NULL_CELL: EvalCell = EvalCell::Value(Value::Null);

fn tri(b: bool) -> Trilean {
    if b {
        Trilean::True
    } else {
        Trilean::False
    }
}

/// `eval.rs:521-545`: the glob-imported variants, the named `PathRef` fields and the nested
/// `grax_core::Value` arms.
fn pred_eq_cell(a: &EvalCell, b: &EvalCell) -> Trilean {
    use EvalCell::*;
    match (a, b) {
        (Value(x), Value(y)) => cmp::pred_eq(x, y),
        (Value(grax_core::Value::Null), _) | (_, Value(grax_core::Value::Null)) => Trilean::Unknown,
        (NodeRef(x), NodeRef(y)) => tri(x == y),
        (EdgeRef(x), EdgeRef(y)) => tri(x == y),
        (
            PathRef {
                nodes: n1,
                edges: e1,
            },
            PathRef {
                nodes: n2,
                edges: e2,
            },
        ) => tri(n1 == n2 && e1 == e2),
        (List(_), List(_))
        | (List(_), Value(grax_core::Value::List(_)))
        | (Value(grax_core::Value::List(_)), List(_)) => Trilean::Unknown,
        (Map(_), Map(_))
        | (Map(_), Value(grax_core::Value::Map(_)))
        | (Value(grax_core::Value::Map(_)), Map(_)) => Trilean::Unknown,
        _ => Trilean::False,
    }
}

/// `execute.rs:237-257`: the `correlated_value` matches over a frame cell.
fn correlated_value(cell: &EvalCell, field: &str) -> Result<Option<Value>, TraverseError> {
    let value = match cell {
        grax_traverse::EvalCell::Value(Value::Map(values)) => values.get(field).cloned(),
        grax_traverse::EvalCell::Map(values) => match values.get(field) {
            Some(grax_traverse::EvalCell::Value(value)) => Some(value.clone()),
            _ => None,
        },
        grax_traverse::EvalCell::Value(value) => Some(value.clone()),
        _ => None,
    };
    if value.is_some() {
        return Ok(value);
    }
    let grax_traverse::EvalCell::NodeRef(node) = cell else {
        return Ok(None);
    };
    // `execute.rs:255-257`: a vanished node is `Dangling("node")`.
    let snapshot: Option<NodeId> = (node.0 != 0).then_some(*node);
    snapshot.ok_or(TraverseError::Dangling("node"))?;
    Ok(None)
}

/// `execute.rs:4340-4344`: a guarded nested match on an evaluated cell.
fn skip_limit(cell: EvalCell) -> Result<u64, ExecError> {
    match cell {
        grax_traverse::EvalCell::Value(Value::Int(n)) if n >= 0 => Ok(n as u64),
        grax_traverse::EvalCell::Value(_) => Err(ExecError::Unsupported("SKIP/LIMIT")),
        _ => Err(ExecError::Unsupported("SKIP/LIMIT")),
    }
}

#[test]
fn eval_cell_takes_the_consumer_shapes() {
    let path = EvalCell::PathRef {
        nodes: vec![NodeId(1), NodeId(2)],
        edges: vec![EdgeId(3)],
    };
    assert!(matches!(pred_eq_cell(&path, &path.clone()), Trilean::True));
    assert!(matches!(pred_eq_cell(&NULL_CELL, &path), Trilean::Unknown));
    assert!(matches!(
        pred_eq_cell(&EvalCell::NodeRef(NodeId(1)), &EvalCell::EdgeRef(EdgeId(1))),
        Trilean::False
    ));
    assert!(matches!(
        pred_eq_cell(
            &EvalCell::List(vec![]),
            &EvalCell::Value(Value::List(vec![]))
        ),
        Trilean::Unknown
    ));
    assert!(matches!(
        pred_eq_cell(
            &EvalCell::Map(BTreeMap::new()),
            &EvalCell::Map(BTreeMap::new())
        ),
        Trilean::Unknown
    ));

    let runtime = EvalCell::Map(BTreeMap::from([(
        "k".to_string(),
        EvalCell::Value(Value::Int(1)),
    )]));
    let stored = EvalCell::Value(Value::Map(BTreeMap::from([(
        "k".to_string(),
        Value::Int(2),
    )])));
    assert!(matches!(
        correlated_value(&runtime, "k"),
        Ok(Some(Value::Int(1)))
    ));
    assert!(matches!(
        correlated_value(&stored, "k"),
        Ok(Some(Value::Int(2)))
    ));
    assert!(matches!(
        correlated_value(&EvalCell::NodeRef(NodeId(5)), "k"),
        Ok(None)
    ));
    assert!(matches!(
        correlated_value(&EvalCell::NodeRef(NodeId(0)), "k"),
        Err(TraverseError::Dangling("node"))
    ));
    assert_eq!(skip_limit(EvalCell::Value(Value::Int(4))).ok(), Some(4));
    assert!(skip_limit(EvalCell::Value(Value::Int(-1))).is_err());
    assert!(skip_limit(EvalCell::Empty).is_err());
}

// ---- Predicate, ProjectFn, Frame -----------------------------------------------------------

/// `execute.rs:3172-3191`: a `ProjectFn` that moves a captured slot and lists a path's edges.
fn path_edges<'t>(path_slot: usize, reversed: bool) -> ProjectFn<'t> {
    Box::new(move |frame: &Frame| {
        let mut edges = match frame.get(path_slot) {
            grax_traverse::EvalCell::PathRef { edges, .. } => edges.clone(),
            _ => {
                return Err(TraverseError::Dangling("variable-length path slot"));
            }
        };
        if reversed {
            edges.reverse();
        }
        Ok(grax_traverse::EvalCell::List(
            edges
                .into_iter()
                .map(grax_traverse::EvalCell::EdgeRef)
                .collect(),
        ))
    })
}

/// `execute.rs:4420-4425`.
fn slot_read_fn<'a>(slot: usize) -> ProjectFn<'a> {
    Box::new(move |frame: &Frame| Ok(frame.get(slot).clone()))
}

/// `execute.rs:3615-3648`: a `KeepFn` capturing non-`Send` borrowed locals, reading slots through
/// `node_at` and `get(..).as_edge()`.
fn residual_keep<'t>(checks: &'t [usize], seen: &'t std::cell::Cell<u32>) -> KeepFn<'t> {
    Box::new(move |frame: &Frame| -> Result<bool, TraverseError> {
        for &slot in checks {
            seen.set(seen.get() + 1);
            if slot == 0 {
                let id = frame.node_at(slot)?;
                (id.0 != 0)
                    .then_some(id)
                    .ok_or(TraverseError::Dangling("node"))?;
            } else {
                let eid = frame
                    .get(slot)
                    .as_edge()
                    .ok_or(TraverseError::SlotNotNode(slot))?;
                (eid.0 != 0)
                    .then_some(eid)
                    .ok_or(TraverseError::Dangling("edge"))?;
            }
        }
        Ok(true)
    })
}

#[test]
fn closures_take_the_consumer_shapes() {
    // `grax/tests/embedded_gate.rs:1697-1699`.
    let filter: Predicate<'_> = Box::new(|_frame| -> Result<bool, TraverseError> { Ok(true) });
    let frame = Frame::new(2, Caps::default().max_path_len);
    assert!(matches!(filter(&frame), Ok(true)));

    let seen = std::cell::Cell::new(0);
    let none: [usize; 0] = [];
    assert!(matches!(residual_keep(&none, &seen)(&frame), Ok(true)));
    assert!(matches!(
        residual_keep(&[0], &seen)(&frame),
        Err(TraverseError::SlotNotNode(0))
    ));
    assert!(matches!(
        residual_keep(&[1], &seen)(&frame),
        Err(TraverseError::SlotNotNode(1))
    ));
    assert_eq!(seen.get(), 2);

    assert!(matches!(
        path_edges(1, true)(&frame),
        Err(TraverseError::Dangling("variable-length path slot"))
    ));
    assert!(matches!(slot_read_fn(0)(&frame), Ok(EvalCell::Empty)));
    // A frame is owned by value and moves into its driver.
    let owned = frame;
    assert!(owned.node_at(1).is_err());
}

// ---- OpId, ResultRow -----------------------------------------------------------------------

/// `profile.rs:81-87`: the per-node read of a collected profile.
fn annotate_node(
    node: usize,
    groups: &[Vec<OpId>],
    collect: &CollectProfile,
) -> (u64, Duration, u64) {
    let ids: &[OpId] = groups.get(node).map(Vec::as_slice).unwrap_or(&[]);
    let (rows, time_coarse) = match ids.last() {
        Some(&id) => (collect.rows_for(id), collect.time_coarse_for(id)),
        None => (0, Duration::ZERO),
    };
    let work = ids.iter().map(|&id| collect.work_for(id)).sum();
    (rows, time_coarse, work)
}

/// `grax/src/result_set.rs:590-600`.
fn sorted_ints(rows: &[ResultRow], col: usize) -> Vec<i64> {
    let mut v: Vec<i64> = rows
        .iter()
        .map(|row| match &row[col] {
            ResultCell::Value(Value::Int(i)) => *i,
            other => panic!("expected an Int at column {col}, got {other:?}"),
        })
        .collect();
    v.sort();
    v
}

#[test]
fn op_ids_and_result_rows_take_the_consumer_shapes() {
    // `execute.rs:5128-5131`.
    let groups = vec![vec![OpId(3)], vec![OpId(1), OpId(2)], vec![OpId(0)]];
    assert_eq!(
        groups,
        vec![vec![OpId(3)], vec![OpId(1), OpId(2)], vec![OpId(0)]]
    );
    let collect = CollectProfile::new(4);
    assert_eq!(annotate_node(9, &groups, &collect), (0, Duration::ZERO, 0));
    // `grax/src/result_set.rs:399`: batches are `Vec<ResultRow>`.
    let batch: Vec<ResultRow> = vec![
        vec![ResultCell::Value(Value::Int(2))],
        vec![ResultCell::Value(Value::Int(1))],
    ];
    assert_eq!(sorted_ints(&batch, 0), [1, 2]);
}

// ---- ExecCtx, operators and profiling ------------------------------------------------------

/// `execute.rs:2657`.
type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `execute.rs:3248-3262`: a closure typed over the context, reading `ctx.governor`, as the
/// applied-seek closures are (the real `AppliedSeekFn` is mirrored in `consumer_contract_seek.rs`).
type CtxReadFn<'t, P> = Box<dyn Fn(&Frame, &ExecCtx<'_, P>) -> Result<usize, TraverseError> + 't>;

/// The `Compiler` fields the V1 shapes touch (`execute.rs:2660-2880`).
struct Compiler<'t, P> {
    profile: &'t P,
    timed: bool,
    incoming: Option<BoxedOp<'t, P>>,
    next_id: u16,
}

impl<'t, P: ProfileSink + 't> Compiler<'t, P> {
    fn fresh_id(&mut self) -> OpId {
        let id = OpId(self.next_id);
        self.next_id += 1;
        id
    }

    /// `execute.rs:2771-2777`.
    fn maybe_timed(&self, id: OpId, op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
        if self.timed {
            Box::new(Timed::new(id, op))
        } else {
            op
        }
    }

    /// `execute.rs:2864-2878`: the `Unit` base, chained or not.
    fn compile_unit(&mut self) -> BoxedOp<'t, P> {
        match self.incoming.take() {
            Some(op) => {
                let id = self.fresh_id();
                self.maybe_timed(id, Box::new(ScopeMark::new(id, op)))
            }
            None => {
                let id = self.fresh_id();
                self.maybe_timed(id, Box::new(SingleRow::new(id)))
            }
        }
    }

    /// `build_set`: it reads while compiling, so it records its candidates through the compiler's
    /// `&'t P`.
    fn record_build_set(&mut self, ids: &[NodeId]) -> OpId {
        let id = self.fresh_id();
        self.profile.record_work(id, ids.len() as u64);
        id
    }

    fn seek_fn(&self) -> CtxReadFn<'t, P> {
        Box::new(move |frame, ctx: &ExecCtx<'_, P>| {
            let bound = usize::from(frame.node_at(0).is_ok());
            Ok(ctx.governor.cap() + bound)
        })
    }
}

/// `execute.rs:2125-2141`: the drive builds its context from independent borrows.
fn drive<'t, P>(
    root: &mut BoxedOp<'t, P>,
    profile: &P,
    governor: &MemoryGovernor,
    caps: Caps,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    frame: &mut Frame,
) -> Result<u64, ExecError>
where
    P: ProfileSink + 't,
{
    let mut ctx = ExecCtx::new(profile, governor, caps);
    if let Some(token) = cancel {
        ctx = ctx.with_cancel(token.clone());
    }
    if let Some(deadline) = deadline {
        ctx = ctx.with_deadline(deadline);
    }
    let mut rows = 0;
    while root.next(frame, &ctx)? {
        rows += 1;
    }
    Ok(rows)
}

/// `execute.rs:3428-3438`: a cancel-first control poll before any cursor opens.
fn poll_control<P: ProfileSink>(
    profile: &P,
    governor: &MemoryGovernor,
    caps: Caps,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
) -> Result<(), TraverseError> {
    let mut control = ExecCtx::new(profile, governor, caps);
    if let Some(cancel) = cancel {
        control = control.with_cancel(cancel.clone());
    }
    if let Some(deadline) = deadline {
        control = control.with_deadline(deadline);
    }
    control.check_control()?;
    Ok(())
}

#[test]
fn a_compiled_chain_drives_and_profiles() -> Result<(), ExecError> {
    // `tests/phase5_sink.rs:703-705`.
    let collect = CollectProfile::new(3);
    let governor = MemoryGovernor::new(1 << 20);
    let mut compiler = Compiler {
        profile: &collect,
        timed: true,
        incoming: None,
        next_id: 0,
    };
    let base = compiler.compile_unit();
    compiler.incoming = Some(base);
    let mut root = compiler.compile_unit();
    let built = compiler.record_build_set(&[NodeId(1), NodeId(2)]);
    let caps = Caps::default();
    let mut frame = Frame::new(1, caps.max_path_len);
    let token = CancellationToken::new();
    let deadline = Deadline::after(Duration::from_secs(3600));
    let rows = drive(
        &mut root,
        &collect,
        &governor,
        caps,
        Some(&token),
        Some(deadline),
        &mut frame,
    )?;
    assert_eq!(rows, 1);
    let ctx = ExecCtx::new(&collect, &governor, Caps::default());
    assert_eq!(compiler.seek_fn()(&frame, &ctx).ok(), Some(1 << 20));
    assert_eq!(ctx.caps(), Caps::default());

    let groups = vec![vec![OpId(0)], vec![OpId(1)], vec![built]];
    assert_eq!(annotate_node(0, &groups, &collect).0, 1);
    assert_eq!(annotate_node(1, &groups, &collect).0, 1);
    assert_eq!(annotate_node(2, &groups, &collect).2, 2);
    Ok(())
}

#[test]
fn no_profile_drives_untimed_and_control_polls_cancel_first() -> Result<(), ExecError> {
    let governor = MemoryGovernor::new(1 << 20);
    // `grax/src/producer.rs:303`: `&NoProfile` by reference; `grax/src/fluent.rs:123`: by value.
    let sink = NoProfile;
    let mut compiler = Compiler {
        profile: &sink,
        timed: false,
        incoming: None,
        next_id: 0,
    };
    let mut root = compiler.compile_unit();
    let mut frame = Frame::new(0, 0);
    assert_eq!(
        drive(
            &mut root,
            &NoProfile,
            &governor,
            Caps::default(),
            None,
            None,
            &mut frame
        )?,
        1
    );

    let token = CancellationToken::new();
    assert!(poll_control(&NoProfile, &governor, Caps::default(), Some(&token), None).is_ok());
    token.cancel();
    let expired = Deadline::after(Duration::ZERO);
    let err = poll_control(
        &NoProfile,
        &governor,
        Caps::default(),
        Some(&token),
        Some(expired),
    );
    assert!(matches!(err, Err(TraverseError::Cancelled)));
    Ok(())
}

// ---- coverage guard ------------------------------------------------------------------------

fn crate_file(rel: &str) -> syn::File {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    syn::parse_file(&text).unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", path.display()))
}

/// The tokens of every `#[cfg(..)]` in `attrs`, without whitespace.
fn cfg_tokens(attrs: &[syn::Attribute]) -> Vec<String> {
    let cfgs = attrs.iter().filter_map(|a| match &a.meta {
        syn::Meta::List(list) if list.path.is_ident("cfg") => {
            Some(list.tokens.to_string().replace(' ', ""))
        }
        _ => None,
    });
    cfgs.collect()
}

fn is_pub(vis: &syn::Visibility) -> bool {
    matches!(vis, syn::Visibility::Public(_))
}

/// Leaf names of a `use` tree. `exported` gives a rename's new name; otherwise its original name.
fn use_leaves(tree: &syn::UseTree, exported: bool, out: &mut BTreeSet<String>) {
    match tree {
        syn::UseTree::Path(p) => use_leaves(&p.tree, exported, out),
        syn::UseTree::Name(n) => {
            out.insert(n.ident.to_string());
        }
        syn::UseTree::Rename(r) => {
            out.insert(if exported { &r.rename } else { &r.ident }.to_string());
        }
        syn::UseTree::Glob(_) => {
            out.insert("*".to_string());
        }
        syn::UseTree::Group(g) => g.items.iter().for_each(|t| use_leaves(t, exported, out)),
    }
}

/// Every public name at the crate root of a parsed `lib.rs` whose `cfg` tokens `keep` accepts.
fn root_exports_where(file: &syn::File, keep: impl Fn(&[String]) -> bool) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for item in &file.items {
        let (attrs, vis, name) = match item {
            syn::Item::Use(u) => {
                if is_pub(&u.vis) && keep(&cfg_tokens(&u.attrs)) {
                    use_leaves(&u.tree, true, &mut out);
                }
                continue;
            }
            syn::Item::Fn(i) => (&i.attrs, &i.vis, &i.sig.ident),
            syn::Item::Struct(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Enum(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Trait(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Type(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Const(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Static(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Mod(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Union(i) => (&i.attrs, &i.vis, &i.ident),
            syn::Item::Macro(i) => {
                let exported = i.attrs.iter().any(|a| a.path().is_ident("macro_export"));
                if let (true, Some(ident)) = (exported, &i.ident) {
                    if keep(&cfg_tokens(&i.attrs)) {
                        out.insert(ident.to_string());
                    }
                }
                continue;
            }
            _ => continue,
        };
        if is_pub(vis) && keep(&cfg_tokens(attrs)) {
            out.insert(name.to_string());
        }
    }
    out
}

/// Every ungated public name at the crate root.
fn root_exports(file: &syn::File) -> BTreeSet<String> {
    root_exports_where(file, |cfgs| cfgs.is_empty())
}

/// Every public name at the crate root under exactly `CONTROL_GATE`.
fn gated_root_exports(file: &syn::File) -> BTreeSet<String> {
    root_exports_where(file, |cfgs| cfgs == [CONTROL_GATE])
}

/// Every name this mirror imports from `grax_traverse` (renames by their original name) under
/// `gate`: with `None`, imports with no `cfg` in a file with none; with `Some(g)`, imports whose
/// own and file-level `cfg`s together are exactly `[g]`.
fn mirror_imports(file: &syn::File, gate: Option<&str>) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for item in &file.items {
        if let syn::Item::Use(u) = item {
            let mut cfgs = cfg_tokens(&file.attrs);
            cfgs.extend(cfg_tokens(&u.attrs));
            if cfgs != gate.into_iter().map(str::to_string).collect::<Vec<_>>() {
                continue;
            }
            if let syn::UseTree::Path(p) = &u.tree {
                if p.ident == "grax_traverse" {
                    use_leaves(&p.tree, false, &mut out);
                }
            }
        }
    }
    out
}

/// Every `tests/consumer_contract_*.rs`, parsed.
fn mirror_files() -> Vec<syn::File> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("failed to list `{}`: {e}", dir.display()))
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.starts_with("consumer_contract_") && name.ends_with(".rs"))
        .collect();
    names.sort();
    names
        .iter()
        .map(|name| crate_file(&format!("tests/{name}")))
        .collect()
}

/// Every `control_test::<member>` path in `file`'s functions under exactly `gate` (its own and the
/// file-level `cfg`s together), by the member's name.
fn seam_uses(file: &syn::File, gate: &str) -> BTreeSet<String> {
    struct Uses(BTreeSet<String>);
    impl<'ast> syn::visit::Visit<'ast> for Uses {
        fn visit_path(&mut self, path: &'ast syn::Path) {
            let names: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
            if let Some(at) = names.iter().position(|n| n == "control_test") {
                self.0.extend(names.get(at + 1).cloned());
            }
            syn::visit::visit_path(self, path);
        }
    }
    let mut uses = Uses(BTreeSet::new());
    for item in &file.items {
        if let syn::Item::Fn(f) = item {
            let mut cfgs = cfg_tokens(&file.attrs);
            cfgs.extend(cfg_tokens(&f.attrs));
            if cfgs == [gate] {
                syn::visit::Visit::visit_item_fn(&mut uses, f);
            }
        }
    }
    uses.0
}

/// The exports no mirror file imports under `gate`: the union of every file's imports covers an
/// export.
fn unmirrored(
    exports: &BTreeSet<String>,
    mirrors: &[syn::File],
    gate: Option<&str>,
) -> Vec<String> {
    let imported: BTreeSet<String> = mirrors
        .iter()
        .flat_map(|m| mirror_imports(m, gate))
        .collect();
    exports.difference(&imported).cloned().collect()
}

#[test]
fn every_root_export_is_mirrored() {
    let exports = root_exports(&crate_file("src/lib.rs"));
    let mirrors = mirror_files();
    assert!(mirrors.len() >= 2, "the core and read mirrors are found");
    let missing = unmirrored(&exports, &mirrors, None);
    assert!(
        missing.is_empty(),
        "root exports without a mirror: {missing:?}"
    );
    let expected: BTreeSet<String> = V1_ITEMS
        .iter()
        .chain(V2_ITEMS.iter())
        .chain(V3_ITEMS.iter())
        .chain(V3B_ITEMS.iter())
        .chain(V4_ITEMS.iter())
        .chain(V5A_ITEMS.iter())
        .chain(V5B_ITEMS.iter())
        .chain(V6A_ITEMS.iter())
        .chain(V6B_ITEMS.iter())
        .chain(V7_ITEMS.iter())
        .chain(V8_ITEMS.iter())
        .chain(V9_ITEMS.iter())
        .chain(STORED_COUNT_ITEMS.iter())
        .chain(CONTROL_ITEMS.iter())
        .chain(PART_ITEMS.iter())
        .chain(SIZE_ITEMS.iter())
        .chain(VIEW_ITEMS.iter())
        .chain(ID_SEEK_ITEMS.iter())
        .map(|s| s.to_string())
        .collect();
    assert_eq!(
        exports, expected,
        "the crate root is exactly the §1a surface plus the V2, V3, V3b, V4, V5a, V5b, V6a, V6b, V7, V8, V9, stored-count, control, part, size, view and id-seek names"
    );
    assert_eq!(
        exports.len(),
        80,
        "V1, V2, V3, V3b, V4, V5a, V5b, V6a, V6b, V7, V8, V9, stored-count, control, part, size, view and id-seek names do not overlap"
    );
}

#[test]
fn every_gated_root_export_is_listed_and_mirrored() {
    let lib = crate_file("src/lib.rs");
    let gated = gated_root_exports(&lib);
    let expected: BTreeSet<String> = GATED_ITEMS.iter().map(|s| s.to_string()).collect();
    assert_eq!(
        gated, expected,
        "the gated root names are exactly GATED_ITEMS"
    );
    let any_cfg = root_exports_where(&lib, |cfgs| !cfgs.is_empty());
    assert_eq!(any_cfg, gated, "no root export sits under another gate");
    let consumer: BTreeSet<String> = GATED_CONSUMER_ITEMS.iter().map(|s| s.to_string()).collect();
    assert!(consumer.is_subset(&gated));
    let missing = unmirrored(&consumer, &mirror_files(), Some(MIRROR_GATE));
    assert!(
        missing.is_empty(),
        "gated consumer names without a mirror under `{MIRROR_GATE}`: {missing:?}"
    );
    let seam = root_exports(&crate_file("src/control_test.rs"));
    let members: BTreeSet<String> = GATED_CONSUMER_MEMBERS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let absent: Vec<_> = members.difference(&seam).collect();
    assert!(
        absent.is_empty(),
        "consumer members not in `control_test`: {absent:?}"
    );
    let used: BTreeSet<String> = mirror_files()
        .iter()
        .flat_map(|m| seam_uses(m, MIRROR_GATE))
        .collect();
    let unused: Vec<_> = members.difference(&used).collect();
    assert!(
        unused.is_empty(),
        "consumer `control_test` members no mirror uses under `{MIRROR_GATE}`: {unused:?}"
    );
}

#[test]
fn the_guard_sees_items_renames_and_skips_gated_code() {
    let planted = syn::parse_file(
        "pub use a::{B, C as D};\npub fn f() {}\npub mod m {}\nfn private() {}\n\
         #[cfg(feature = \"x\")]\npub mod gated {}\n#[cfg(test)]\npub use z::Y;\n\
         pub(crate) struct Inner;\n",
    )
    .expect("the planted lib parses");
    let names: Vec<_> = root_exports(&planted).into_iter().collect();
    assert_eq!(names, ["B", "D", "f", "m"]);
    let mirror = syn::parse_file("use grax_traverse::{B, C as D};\nuse other::E;\n")
        .expect("the planted mirror parses");
    let names: Vec<_> = mirror_imports(&mirror, None).into_iter().collect();
    assert_eq!(names, ["B", "C"]);

    let planted = syn::parse_file(
        "#[cfg(any(test, feature = \"control-test\"))]\npub mod seam {}\n\
         #[cfg(any(test, feature = \"control-test\"))]\npub use a::Live;\n\
         #[cfg(feature = \"control-test\")]\npub mod other {}\npub fn open() {}\n",
    )
    .expect("the planted gated lib parses");
    let names: Vec<_> = gated_root_exports(&planted).into_iter().collect();
    assert_eq!(names, ["Live", "seam"]);
    let names: Vec<_> = root_exports_where(&planted, |c| !c.is_empty())
        .into_iter()
        .collect();
    assert_eq!(names, ["Live", "other", "seam"]);
    let mirror = syn::parse_file(
        "#[cfg(feature = \"control-test\")]\nuse grax_traverse::Gated;\n\
         use grax_traverse::Plain;\n#[cfg(test)]\nuse grax_traverse::Neither;\n",
    )
    .expect("the planted gated mirror parses");
    let names: Vec<_> = mirror_imports(&mirror, Some(MIRROR_GATE))
        .into_iter()
        .collect();
    assert_eq!(names, ["Gated"]);
    let names: Vec<_> = mirror_imports(&mirror, None).into_iter().collect();
    assert_eq!(names, ["Plain"]);
    let whole = syn::parse_file("#![cfg(feature = \"control-test\")]\nuse grax_traverse::Whole;\n")
        .expect("the planted gated file parses");
    assert!(mirror_imports(&whole, None).is_empty());
    let names: Vec<_> = mirror_imports(&whole, Some(MIRROR_GATE))
        .into_iter()
        .collect();
    assert_eq!(names, ["Whole"]);

    let exports: BTreeSet<String> = ["First", "Second", "Neither"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mirrors = [
        syn::parse_file("use grax_traverse::First;\n").expect("first mirror parses"),
        syn::parse_file("use grax_traverse::{Second};\nuse elsewhere::Neither;\n")
            .expect("second mirror parses"),
    ];
    assert_eq!(unmirrored(&exports, &mirrors, None), ["Neither"]);
    let uses = syn::parse_file(
        "#[cfg(feature = \"control-test\")]\n\
         fn a() { control_test::Used::<control_test::In>::f(); }\n\
         fn b() { control_test::Ungated(); }\n#[cfg(test)]\nfn c() { control_test::Other(); }\n",
    )
    .expect("the planted seam user parses");
    let names: Vec<_> = seam_uses(&uses, MIRROR_GATE).into_iter().collect();
    assert_eq!(names, ["In", "Used"]);
    assert_eq!(
        unmirrored(&exports, &mirrors, Some(MIRROR_GATE)),
        ["First", "Neither", "Second"]
    );
}
