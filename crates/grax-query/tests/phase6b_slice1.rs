//! Core-P6B Slice 1 gate. Sub-slice 1b, story 1: ADR-082 axis-B value-anchor admission through the
//! total inert marker. Binder admission (R24) is this slice's job; the per-row/once correlated seek
//! execution such a component needs (R09/R23) is Slice 3's, so every admitted case here must fail
//! at executor compilation with `ExecError::Unsupported` -- never a real scan, never a mutation.
//!
//! Story 2 extends the same file: ADR-082 axis-A same-part admission (a bridging `CREATE` joining
//! two whole-query-disjoint, `MATCH`-origin components), first-binding provenance, the whole-query
//! `>2` ceiling, and axis-A's precedence over Story 1's clause-6 cap. Axis-A-admitted forms route
//! through the identical marker Story 1 already built -- no new execution-side machinery.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use grax_core::MemoryGovernor;
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile, execute_write_and_commit,
    execute_write_and_commit_logged, lower_physical, lower_statement, parse_statement,
    push_down_filters, render_plan, select_seed_and_order, BindError, BoundParsedStatement,
    BoundStatement, ExecError, ExprKind, LogicalPlan, LogicalStatement, PhysicalOp,
    PhysicalParsedStatement, PhysicalPlan, PhysicalStatement, ProfileOutcome, QueryLogCtx,
    ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

// ============================================================================================
// A minimal capturing `tracing::Subscriber` (mirrors `phase4_querylog.rs`'s own, self-contained
// per-file copy -- there is no shared test-support module for this crate's phase test files) --
// used only by the query-log-classification test below.
// ============================================================================================

type CapturedEvent = BTreeMap<String, String>;

#[derive(Clone, Default)]
struct CapturingSubscriber {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

struct RecordVisitor<'a>(&'a mut CapturedEvent);

impl Visit for RecordVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl Subscriber for CapturingSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = CapturedEvent::new();
        event.record(&mut RecordVisitor(&mut fields));
        self.events.lock().unwrap().push(fields);
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

/// Run `f` under a fresh capturing subscriber and return every event it captured.
fn capture(f: impl FnOnce()) -> Vec<CapturedEvent> {
    let sub = CapturingSubscriber::default();
    let events = sub.events.clone();
    tracing::subscriber::with_default(sub, f);
    let captured = events.lock().unwrap().clone();
    captured
}

/// Interns the label/prop-key names every fixture below needs. Nothing reads the interned ids
/// directly (every fixture resolves them by name through the real `Catalog` at bind/execute time),
/// so this returns nothing -- it exists purely for its interning side effect, done once up front so
/// `has_unknown_name` never short-circuits a fixture to `EmptyScan` before axis-B ever runs.
fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.intern_propkey("age").unwrap();
    w.commit().unwrap();
}

fn bind_only(db: &Database, src: &str) -> Result<BoundParsedStatement, BindError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    bind_statement(&parsed, &catalog)
}

fn scopes_and_carried(
    bound: &BoundParsedStatement,
) -> (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) {
    match &bound.statement {
        BoundStatement::Query(q) => q
            .segments
            .iter()
            .map(|s| (s.scope.clone(), s.carried.clone()))
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    }
}

/// Runs the full pure pipeline (bind -> logical -> pushdown -> seed/order -> physical) and returns
/// the physical statement plus the scopes `execute`/`execute_profile` need -- everything short of
/// actually executing, so a test can inspect the produced `PhysicalOp` shape (via `render_plan`)
/// independently of whether execution is expected to succeed.
fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    (physical, scopes)
}

fn run(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn run_profile(db: &Database, src: &str) -> ProfileOutcome {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute_profile(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

/// Plans and executes `src` as a **write** statement against a fresh `WriteTxn`, committing only on
/// success (`execute_write_and_commit` owns the whole commit/rollback lifecycle).
fn run_write_and_commit(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
}

/// The *final* segment's own leaf `Scan` op -- a fixture may open with a plain `WITH` segment (no
/// pattern of its own) before the segment under test, so this targets the last segment rather than
/// assuming exactly one, and descends through whatever `Selection`/`Projection`/etc. wraps the
/// `PatternScan` leaf (`RETURN`'s projection is a stage above the scan, not part of it).
fn segment_scan_op(physical: &PhysicalParsedStatement) -> &PhysicalOp {
    fn descend(plan: &PhysicalPlan) -> &PhysicalOp {
        match plan {
            PhysicalPlan::Scan(op) => op,
            PhysicalPlan::Selection { input, .. }
            | PhysicalPlan::Projection { input, .. }
            | PhysicalPlan::Aggregate { input, .. }
            | PhysicalPlan::OrderBy { input, .. }
            | PhysicalPlan::Skip { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Create { input, .. }
            | PhysicalPlan::SetProp { input, .. }
            | PhysicalPlan::Remove { input, .. }
            | PhysicalPlan::Delete { input, .. } => descend(input),
        }
    }
    let PhysicalStatement::Query(q) = &physical.statement else {
        panic!("fixture is a Query statement");
    };
    let last = q.segments.last().expect("fixture has at least one segment");
    descend(last)
}

// ============================================================================================
// Admission: both raw ADR-082 clause 1 syntactic forms bind and reach the marker.
// ============================================================================================

#[test]
fn inline_value_anchor_binds_through_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("inline").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "WITH 1 AS k MATCH (a:Person {key: k}) RETURN a";
    bind_only(db, src).expect("axis-B inline form must bind, not PatternNotConnected");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "an admitted-but-unexecuted component must lower to the inert marker, not a real scan"
    );

    let err = run(db, src).unwrap_err();
    assert!(
        matches!(err, ExecError::MissingIndex(_)),
        "execution must refuse before compiling any real operator, got {err:?}"
    );
    assert_eq!(
        err.code(),
        grax_core::ErrorCode::UnsupportedStatement,
        "must map to the existing UnsupportedStatement public code, not a new taxonomy"
    );

    owned.close().unwrap();
}

#[test]
fn where_value_anchor_binds_through_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("where").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "WITH 1 AS k MATCH (a:Person) WHERE a.key = k RETURN a";
    bind_only(db, src).expect("axis-B WHERE form must bind, not PatternNotConnected");

    let err = run(db, src).unwrap_err();
    assert!(matches!(err, ExecError::MissingIndex(_)));

    owned.close().unwrap();
}

#[test]
fn where_value_anchor_reversed_operand_order_binds() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("where-rev").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The carried source on the left, the property access on the right -- ADR-082 imposes no
    // operand order on "equates the property to" a carried source.
    let src = "WITH 1 AS k MATCH (a:Person) WHERE k = a.key RETURN a";
    bind_only(db, src).expect("reversed operand order must still qualify");

    let err = run(db, src).unwrap_err();
    assert!(matches!(err, ExecError::MissingIndex(_)));

    owned.close().unwrap();
}

#[test]
fn carried_vertex_property_source_binds_through_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("vertex-prop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `a` is a carried *vertex*, not a carried plain value -- ADR-082's "carried vertex's property"
    // source, distinct from the `WITH k` scalar-value source the other tests use.
    let src = "MATCH (a:Person) WITH a MATCH (b:Person) WHERE b.key = a.age RETURN a, b";
    bind_only(db, src).expect("a carried vertex's own property must qualify as a source");

    let err = run(db, src).unwrap_err();
    assert!(matches!(err, ExecError::MissingIndex(_)));

    owned.close().unwrap();
}

#[test]
fn property_access_rooted_in_carried_other_binds_through_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("other-prop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `r` is a carried plain scalar (`ScopeKind::Other`, not a vertex), and the source is a
    // *property access rooted in it* (`r.age`) -- distinct from `where_value_anchor_binds_through_
    // marker`'s bare-`Other`-variable source (`r` alone) and from `carried_vertex_property_source_
    // binds_through_marker`'s carried-`Node`-property source. Binding never evaluates `r`'s actual
    // value, so `r.age`'s runtime type (`1` is not a map) is irrelevant here -- only its *shape*
    // (a one-level property access rooted in a carried `Other` variable) matters at bind time.
    let src = "WITH 1 AS r MATCH (a:Person) WHERE a.key = r.age RETURN a";
    bind_only(db, src)
        .expect("a property access rooted in a carried Other value must qualify as a source");

    let err = run(db, src).unwrap_err();
    assert!(matches!(err, ExecError::MissingIndex(_)));

    owned.close().unwrap();
}

// ============================================================================================
// Non-admission: every named non-qualifying shape remains exactly today's PatternNotConnected.
// ============================================================================================

#[test]
fn edge_property_pseudo_anchor_still_rejected() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("edge-prop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `r` is an edge slot, carried into the second part -- an edge's own property never qualifies
    // as a value-anchor source (indexes are node-only, ADR-059).
    let src =
        "MATCH (x:Person)-[r:KNOWS]->(y:Person) WITH r MATCH (a:Person) WHERE a.key = r.since \
         RETURN a";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "an edge-anchored WHERE equality must never satisfy axis-B, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn edge_owned_where_equality_never_anchors_anything() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("edge-target-where").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `r.key = k` is a real, evaluated equality whose base names an *edge* slot -- it is checked
    // (not skipped), but `where_clause_anchors_slot`'s slot-resolution never matches a node's own
    // slot, so it falls through to ordinary rejection rather than being excluded by a special
    // edge-only rule. `a`/`b` have no other anchor, so the statement retains its connectivity error.
    let src = "WITH 1 AS k MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE r.key = k RETURN r";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "an edge-owned WHERE equality must never anchor any node, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn edge_owned_inline_property_never_anchors_anything() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("edge-target-inline").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The inline form's analogue: `{key: k}` sits on the *relationship* pattern, not either node.
    // `component_value_anchor_span` only ever iterates `graph.nodes`, so this is never inspected at
    // all; `a`/`b` remain unanchored and the statement takes the same error path as if the inline map were
    // absent.
    let src = "WITH 1 AS k MATCH (a:Person)-[r:KNOWS {key: k}]->(b:Person) RETURN r";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "an edge's own inline property map must never anchor any node, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn where_conjunction_wrapped_equality_not_recognized() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("conj").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The WHERE clause's own top AST node is `AND`, not the bare equality -- ADR-082 requires the
    // equality to *be* the top-level shape, not merely be contained somewhere inside it.
    let src = "WITH 1 AS k MATCH (a:Person) WHERE a.key = k AND true RETURN a";
    let err = bind_only(db, src).unwrap_err();
    assert!(matches!(err, BindError::PatternNotConnected { .. }));

    owned.close().unwrap();
}

#[test]
fn two_value_anchored_siblings_without_bridge_rejected() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("two-siblings").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Two independently value-anchored components, no bridging CREATE at all -- ADR-082 clause 6's
    // cap (axis A does not exist until Story 2, so this is unconditional here).
    let src = "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}), (b:Person {key: k}) RETURN a, b";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "more than one value-anchored sibling with no bridge must stay rejected, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn two_value_anchored_siblings_split_across_with_boundary_without_bridge_rejected() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("two-siblings-cross-with").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Holistic slice-1 audit finding: the same ADR-082 clause 6 cap as
    // `two_value_anchored_siblings_without_bridge_rejected`, but with the two independently
    // value-anchored siblings split across a `WITH` boundary into two different parts rather than
    // sitting in one part's own comma-separated pattern. Clause 6 is a whole-query cap ("at most
    // one independently value-anchored component when axis A never engages"), not a per-part one,
    // so this must reject identically regardless of which part each anchor lands in.
    let src = "WITH 1 AS j MATCH (a:Person {key: j}) WITH a, 2 AS k \
               MATCH (b:Person {key: k}) RETURN a, b";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "two value-anchored siblings split across a WITH boundary, with no bridge, must still \
         reject under the whole-query clause-6 cap, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn unrelated_disjoint_component_still_rejected() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unrelated").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `b` has neither carried identity nor any inline/WHERE equality at all -- unchanged, pre-
    // existing rejection (ADR-066), a pure regression check.
    let src = "MATCH (a:Person) WITH a MATCH (b:Person) RETURN a, b";
    let err = bind_only(db, src).unwrap_err();
    assert!(matches!(err, BindError::PatternNotConnected { .. }));

    owned.close().unwrap();
}

#[test]
fn where_clause_only_anchors_its_own_match_clauses_node() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("where-owner").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `WHERE a.key = k` is attached to the *second* `MATCH (c)` clause, not to `MATCH (a)` -- ADR-082
    // requires a WHERE equality to anchor only a node its **own** MatchClause introduces. `a` here
    // has no qualifying anchor of its own (its own MatchClause carries no WHERE at all), so it must
    // remain rejected even though a syntactically-present equality elsewhere in the part happens to
    // mention it.
    let src =
        "MATCH (c:Person) WITH c, 1 AS k MATCH (a:Person) MATCH (c) WHERE a.key = k RETURN a, c";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a WHERE clause must never anchor a node outside its own MatchClause, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn where_anchored_component_coexists_with_an_ordinary_carried_component() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("where-owner-positive").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `c` is re-matched from carried scope (`MATCH (c)` reuses its existing binding, per
    // `NodeBinding::Reused` -- ordinary vertex-identity connectivity, unrelated to axis-B), so its
    // component is admitted the pre-existing way and cannot mask whether `a`'s value-anchor
    // admission (via its own `WHERE`, same `MatchClause`) works. Both mechanisms are exercised in
    // one statement; only `a`'s component needs the marker.
    let src = "MATCH (c:Person) WITH c, 1 AS k MATCH (c), (a:Person) WHERE a.key = k RETURN a, c";
    bind_only(db, src)
        .expect("an ordinary carried component and a value-anchored sibling must coexist and bind");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the part as a whole still lowers to the marker, since one of its components is unexecuted"
    );

    owned.close().unwrap();
}

#[test]
fn deep_property_chain_does_not_qualify() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("deep-chain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `r.age.key` is a two-level chain -- ADR-082 admits only a *one*-level property access rooted
    // in a carried source, never a deeper chain.
    let src = "MATCH (r:Person) WITH r MATCH (a:Person) WHERE a.key = r.age.key RETURN a, r";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a two-level property-access chain must not qualify as a value-anchor source, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn marked_part_never_produces_a_pattern_scan_logical_plan() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("no-pattern-scan").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Structural proof that `compute_order` (a fallible storage read) is never reached for a marked
    // part: the intermediate `LogicalPlan` for the final segment must be the dedicated `Unsupported`
    // leaf, never a `PatternScan` (however seed-annotated) wrapped in anything else.
    let src = "WITH 1 AS k MATCH (a:Person {key: k}) RETURN a";
    let bound = bind_only(db, src).expect("must bind");
    let logical = lower_statement(&bound);
    let LogicalStatement::Query(q) = &logical.statement else {
        panic!("fixture is a Query statement");
    };
    fn contains_pattern_scan(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::PatternScan(_) => true,
            LogicalPlan::Unsupported { .. } => false,
            LogicalPlan::ApplySeek { .. } => false,
            LogicalPlan::ApplyUnwind { child, .. } => {
                child.as_deref().is_some_and(contains_pattern_scan)
            }
            LogicalPlan::Selection { input, .. }
            | LogicalPlan::Projection { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::OrderBy { input, .. }
            | LogicalPlan::Skip { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Create { input, .. }
            | LogicalPlan::SetProp { input, .. }
            | LogicalPlan::Remove { input, .. }
            | LogicalPlan::Delete { input, .. } => contains_pattern_scan(input),
        }
    }
    let last = q.segments.last().expect("at least one segment");
    assert!(
        !contains_pattern_scan(last),
        "a marked part must lower directly to the Unsupported leaf, never a PatternScan"
    );

    owned.close().unwrap();
}

#[test]
fn unsupported_marker_takes_precedence_over_unknown_name() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("precedence").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    // Deliberately does not intern "UnknownLabel" -- `has_unknown_name` would otherwise apply.

    // Both conditions hold at once: the pattern names a label the catalog has never interned, *and*
    // the same component is value-anchor-admitted. Because the marker is decided at bind time and
    // short-circuits before any `PatternGraphPlan`/`has_unknown_name` check ever runs (the marker
    // replaces the whole segment's LogicalPlan, so `has_unknown_name` is structurally unreachable),
    // this must fail with `ExecError::Unsupported` -- never silently succeed with zero rows via
    // `EmptyScan`.
    let src = "WITH 1 AS k MATCH (a:UnknownLabel {key: k}) RETURN a";
    bind_only(db, src)
        .expect("must still bind -- value-anchor admission doesn't need a known label");

    let err = run(db, src).unwrap_err();
    assert!(
        matches!(err, ExecError::MissingIndex(_)),
        "the unsupported marker must take precedence over an unknown-name EmptyScan, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn unsupported_component_alongside_an_unrelated_write_prevents_any_mutation() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("no-mutation").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    {
        // A marker-admitted read sits in the same part as a completely unrelated `CREATE` (no bridge,
        // no shared variable) -- the whole statement must fail before the
        // `CREATE` ever runs, leaving no durable trace after reopen.
        let src = "WITH 1 AS k MATCH (a:Person {key: k}) CREATE (:Person {age: 999}) RETURN a";
        let parsed = parse_statement(src).expect("must parse");
        let catalog = db.catalog().unwrap();
        let bound = bind_statement(&parsed, &catalog).expect("must bind");
        let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
            scopes_and_carried(&bound);
        let logical = lower_statement(&bound);
        let pushed = push_down_filters(logical, &scopes);
        let w = db.begin_write().unwrap();
        {
            let view = w.local_read();
            let stats = StoreGraphStats::new(&view);
            let index = PropIndex::new(&view);
            let catalog = db.catalog().unwrap();
            let seeded =
                select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
            let physical = lower_physical(seeded, &index);
            let topo = StoreProductTopology::new(w.local_read());
            let write_catalog = w.catalog();
            let gov = MemoryGovernor::new(1 << 20);
            let result = grax_query::execute_write(
                &physical,
                &scopes,
                &topo,
                &write_catalog,
                &w,
                &HashMap::new(),
                db.database_id(),
                &gov,
                Caps::default(),
                None,
                None,
            );
            assert!(
                matches!(result, Err(ExecError::MissingIndex(_))),
                "the unrelated write must never run once any component is admitted-but-unsupported"
            );
            drop(result);
            drop(topo);
            drop(write_catalog);
        }
        drop(catalog);
        drop(w);

        // A fresh, ordinary read-only query is the most direct "nothing committed" proof available
        // through this crate's own public surface without reaching into `grax-storage` internals.
        let count_src = "MATCH (p:Person {age: 999}) RETURN p";
        let count_result = run(db, count_src).expect("a plain literal-anchored read must execute");
        assert_eq!(
            count_result.rows.len(),
            0,
            "no node from the aborted statement's CREATE may be observable after reopen"
        );
    }
    owned.close().unwrap();
}

#[test]
fn connectivity_is_still_structural_not_predicate_aware_for_whole_node_identity() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("whole-identity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `b = a` compares whole node identity, not a property -- neither side is a PropertyAccess, so
    // this is not axis-B's shape at all (ADR-066's pre-existing, unrelated divergence).
    let src = "MATCH (a:Person) WITH a MATCH (b:Person) WHERE b = a RETURN a, b";
    let err = bind_only(db, src).unwrap_err();
    assert!(matches!(err, BindError::PatternNotConnected { .. }));

    owned.close().unwrap();
}

#[test]
fn carried_free_part_axis_b_is_a_no_op() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("carried-free").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The leading part has nothing carried into it at all -- a value-anchor source needs something
    // carried to read, so this is exactly today's unconditional "exactly one component" rule,
    // untouched by axis-B.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) RETURN a, b";
    let err = bind_only(db, src).unwrap_err();
    assert!(matches!(err, BindError::PatternNotConnected { .. }));

    owned.close().unwrap();
}

// ============================================================================================
// EXPLAIN / PROFILE surface the marker honestly.
// ============================================================================================

#[test]
fn explain_renders_unsupported_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("explain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "WITH 1 AS k MATCH (a:Person {key: k}) RETURN a";
    let (physical, _) = plan(db, src);
    let doc = render_plan(&physical);
    let rendered = format!("{doc:?}");
    assert!(
        rendered.contains("Unsupported"),
        "EXPLAIN must render the marker node, got {rendered}"
    );

    owned.close().unwrap();
}

#[test]
fn profile_over_marker_reports_failed_unsupported() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("profile").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "WITH 1 AS k MATCH (a:Person {key: k}) RETURN a";
    let outcome = run_profile(db, src);
    match outcome {
        ProfileOutcome::Failed(ExecError::MissingIndex(_)) => {}
        other => panic!("expected ProfileOutcome::Failed(MissingIndex), got {other:?}"),
    }

    owned.close().unwrap();
}

// ============================================================================================
// Story 2: axis-A same-part admission (a bridging CREATE joining two whole-query-disjoint,
// MATCH-origin components), first-binding provenance, the whole-query >2 ceiling, and axis-A's
// precedence over Story 1's clause-6 cap.
// ============================================================================================

#[test]
fn same_part_comma_bridge_with_inline_literals_now_lowers_to_applyseek() {
    // Sub-slice 1c Story 1 turns this exact fixture -- a same-part, two-component, inline-literal
    // bridge -- from 1b's inert marker into real ApplySeek capability (ADR-078/079/082). The
    // marker-only assertion this test carried under 1b is intentionally superseded here; the
    // dedicated coverage for the new capability lives in phase6c_slice1.rs.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("axis-a-comma").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a same-part comma bridge must bind, not PatternNotConnected");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "an eligible uncorrelated inline-literal bridge must lower to a real ApplySeek, not the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn same_part_chained_match_bridge_is_promoted_to_applyseek() {
    // Sub-slice 1c Story 2 generalizes Story 1's comma-only classifier to the chained-`MATCH`
    // layout -- the same-part pattern already folds to the identical `seg.pattern` as comma at bind
    // time, so nothing about *this* fixture's own admission changes; only its execution shape does.
    // The marker-only assertion this test carried under 1b/1c-Story-1 is intentionally superseded
    // here; the dedicated multiplicity/terminal-projection coverage for the newly-executable layout
    // lives in `phase6c_slice1.rs`.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("axis-a-chained").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a same-part chained-MATCH bridge must bind identically to comma");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "an eligible chained-MATCH inline-literal bridge must lower to a real ApplySeek, not the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn two_value_anchored_siblings_with_bridge_binds_through_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-both-value-anchored").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Both anchors independently qualify for axis-B (Story 1), but axis-A engages first because a
    // qualifying bridge exists -- ADR-082's own admission *test* is axis-B-status-independent. This
    // is a correlated/value-anchored axis-A bridge, not the uncorrelated inline-literal subset 1c
    // owns, so it stays marker-backed pending Slice 3 exactly like axis B -- admission being
    // status-independent does not make execution status-independent. Must reach the marker, never
    // `PatternNotConnected` (which the *unbridged* form still gets, per Story 1's own
    // `two_value_anchored_siblings_without_bridge_rejected`).
    let src = "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}), (b:Person {key: k}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("two bridged value-anchored siblings must bind through axis-A, not clause 6's cap");

    let err = run(db, src).unwrap_err();
    assert!(matches!(err, ExecError::MissingIndex(_)));

    owned.close().unwrap();
}

#[test]
fn mixed_anchor_status_bridge_binds_through_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("axis-a-mixed").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `a` is literal-anchored (no axis-B needed at all), `b` is value-anchored -- axis-A's
    // admission test is identical regardless of either, both, or neither component's own axis-B
    // status.
    let src = "WITH 1 AS k MATCH (a:Person {key: 5}), (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("mixed literal/value-anchor status must not block axis-A admission");

    let err = run(db, src).unwrap_err();
    assert!(matches!(err, ExecError::MissingIndex(_)));

    owned.close().unwrap();
}

#[test]
fn same_part_third_component_trips_ceiling() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-ceiling-same-part").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082 clause 5's own worked example: `c` is never referenced by the bridge, but the
    // whole-query total is 3, so the statement takes the connectivity error even though the CreateClause itself
    // touches only two of the three components.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}), (c:Person {key: 3}) \
               CREATE (a)-[:R]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "an unused third component must trip the whole-query ceiling, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn cross_part_third_component_trips_whole_query_ceiling() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-ceiling-cross-part").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `c` is bound and folded into the whole-query graph in an *earlier*, `WITH`-separated part,
    // never re-matched in the final part at all -- the ceiling is still whole-query, not per-part,
    // so this must reject exactly like the same-part case above.
    let src = "MATCH (c:Person {key: 3}) WITH c, 1 AS k MATCH (a:Person {key: k}), \
               (b:Person {key: 99}) CREATE (a)-[:R]->(b) RETURN a, b, c";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a third component from an earlier WITH-separated part must still trip the ceiling, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_is_promoted_to_applyseek() {
    // ADR-082's own cross-`WITH` worked example, clause 8: `MATCH (a) WITH a MATCH (b) CREATE
    // (a)-[:R]->(b)`. `{a}` and `{b}` are two topologically disjoint whole-query components from
    // different parts (the union construction does not reset at the `WITH` boundary); the
    // whole-query total is exactly two, bridged by the one-hop `CREATE`. Both anchors are
    // inline-literal, so sub-slice 1c Story 2 generalizes the classifier to promote this exact shape
    // to real `ApplySeek` execution, driving from `a`'s own earlier part -- the marker-only
    // assertion this test carried under 1b/1c-Story-1 is intentionally superseded here; the dedicated
    // multiplicity/terminal-projection coverage lives in `phase6c_slice1.rs`. The case this same
    // shape must still reject in -- a *third*, unused component elsewhere in the statement -- is
    // covered separately by `cross_with_bridge_third_component_still_trips_ceiling` below; a
    // *mixed*-anchor-status sibling (one side value-anchored, not literal) remains marker-backed,
    // covered by `cross_with_bridge_mixed_anchor_status_admits_through_marker` immediately below.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-two-total").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a cross-WITH bridge must bind through axis-A, not PatternNotConnected");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "an eligible cross-WITH inline-literal bridge must lower to a real ApplySeek, not the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_mixed_anchor_status_admits_through_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-mixed-anchor").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The same cross-`WITH` shape, but `b` is value-anchored via a carried scalar (`k`) rather than
    // a literal -- ADR-082 clause 5's admission test is axis-B-status-independent regardless of
    // which side of a `WITH` each anchor lands on (clause 8's own text). This is also the exact
    // statement Codex's review flagged as the same-part-restriction bypass counter-example while
    // Story 2 still owned the same-part restriction; now that Story 3 has correctly lifted it (not
    // bypassed it -- see the design doc), this must bind through the marker.
    let src = "MATCH (a:Person {key: 1}) WITH a, 1 AS k MATCH (b:Person {key: k}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a cross-WITH bridge with a value-anchored far side must bind through axis-A");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "a cross-WITH-admitted mixed-anchor bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn multi_hop_create_path_does_not_qualify_as_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-multi-hop").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Two relationship steps (an intermediate fresh node) -- axis A is *invoked* (the CreateClause
    // touches both `a` and `b`, two whole-query-disjoint components) but the shape is malformed
    // (two steps, not one), so it hard-rejects directly rather than falling through to axis B.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
               CREATE (a)-[:R]->(x:Person)-[:S]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a multi-hop CREATE path must never qualify as an axis-A bridge, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn multiple_create_paths_do_not_qualify_as_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-multi-path").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // One CreateClause, two comma-separated paths -- not a qualifying single-path bridge.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
               CREATE (a)-[:R]->(b), (a)-[:S]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "multiple CREATE paths in one clause must never qualify as an axis-A bridge, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn fresh_endpoint_does_not_qualify_as_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-fresh-endpoint").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The CREATE only touches `a` (reused) and a brand-new node -- `b` is never referenced by any
    // write at all, so it remains a genuinely unused, disjoint component; no qualifying bridge
    // exists.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
               CREATE (a)-[:R]->(:Person {name: 'new'})";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a fresh CREATE endpoint must never qualify as an axis-A bridge, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn non_create_write_does_not_qualify_as_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-non-create").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // No CreateClause at all -- a SET can never be an axis-A bridge, regardless of what it
    // references.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) SET a.age = 1";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a non-CREATE write must never qualify as an axis-A bridge, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn create_origin_node_never_qualifies_as_bridge_endpoint() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-create-origin").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082's own clause-9 worked example: `a`'s first binding is CREATE-origin; a later re-match
    // never changes that. The second CreateClause touches only one MATCH-origin component (`b`), so
    // axis-A never engages, and axis-B's own rule (which still requires `b`'s part to connect to
    // something carried, and finds nothing) leaves the statement rejected exactly as it is today.
    let src = "CREATE (a:Person {key: 1}) WITH a MATCH (a) MATCH (b:Person {key: 2}) \
               CREATE (a)-[:R]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a CREATE-origin node must never count as an axis-A anchor even after a later re-match, \
         got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn ordinary_connected_create_is_not_reclassified() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-ordinary-connected").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The S0.6 diagnostic shape: both CREATE endpoints are already-bound Reused variables reached
    // through *one connected* MATCH (a real edge links them, not two disjoint components) -- this
    // already worked before Slice 1 and must keep executing for real, never being pulled into the
    // marker merely because it also happens to satisfy axis-A's endpoint-binding shape.
    let seed = "CREATE (a:Person {key: 10})-[:OLD]->(b:Person {key: 11})";
    run_write_and_commit(db, seed).expect("seed must commit");

    let src = "MATCH (a:Person {key: 10})-[:OLD]->(b:Person {key: 11}) CREATE (a)-[:NEW]->(b)";
    let (physical, _) = plan(db, src);
    assert!(
        !matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "an ordinary connected CREATE must never lower to the inert marker"
    );

    let result = run_write_and_commit(db, src).expect("an ordinary connected CREATE must execute");
    assert_eq!(
        result.rows.len(),
        1,
        "one matched (a, b) pair, no RETURN -- one zero-column row"
    );

    drop(owned);
    // Reopen and confirm the new edge is durable.
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let db2 = reopened.handle();
    let count_src = "MATCH (a:Person {key: 10})-[:NEW]->(b:Person {key: 11}) RETURN a";
    let after_reopen = run(db2, count_src).expect("read after reopen");
    assert_eq!(
        after_reopen.rows.len(),
        1,
        "the new edge must survive reopen"
    );

    reopened.close().unwrap();
}

#[test]
fn carried_scope_malformed_bridge_still_rejected() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-malformed-carried").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // A carried-scope counter-example to the old (buggy) design: `a` is carried in from an earlier
    // part, and `b`'s component independently qualifies for axis-B's own value-anchor test (Story
    // 1). Before this fix, a malformed (two-hop) axis-A shape fell through to axis-B on failure, and
    // axis-B then wrongly admitted it (the carried `a` component and the lone value-anchored `b`
    // component both pass axis-B's per-part rules in isolation). Axis A's invocation must now
    // hard-reject this directly, never handing it to axis B at all.
    let src = "MATCH (a:Person {key: 1}) WITH a, 1 AS k MATCH (a), (b:Person {key: k}) \
               CREATE (a)-[:R]->(x:Person)-[:S]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a malformed axis-A shape must hard-reject even when a carried component and a lone \
         value-anchored component would otherwise pass axis B, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn two_single_component_create_clauses_do_not_aggregate_into_a_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-per-clause-not-aggregated").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Round 2 review's own counter-example: two sibling `CreateClause`s, each *individually*
    // touching only one component (`a` alone, `b` alone) -- invocation must be evaluated per
    // clause, not by summing touched slots across every `CreateClause` in the part. Neither clause
    // invokes axis A on its own, so this must be `NotInvoked` and fall through to axis B, which
    // admits `b`'s lone value-anchored component through the marker exactly as
    // `carried_free_part_axis_b_is_a_no_op`'s sibling cases already do -- never a hard rejection.
    let src = "MATCH (a:Person {key: 1}) WITH a, 1 AS k MATCH (a), (b:Person {key: k}) \
               CREATE (a)-[:R]->(:Person) CREATE (b)-[:S]->(:Person)";
    bind_only(db, src).expect(
        "two CreateClauses that each individually touch only one component must never be treated \
         as a bridge; the part should admit through axis B's value-anchor marker instead",
    );

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the axis-B-admitted part must still lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn two_separate_create_clauses_do_not_qualify_as_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-two-clauses").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Two separate `CreateClause`s, each individually shaped like a qualifying one-hop bridge --
    // axis A requires exactly one `CreateClause` among the part's writes, so this is invoked (both
    // touch `a` and `b`) but malformed, and must hard-reject rather than being read as "no bridge."
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
               CREATE (a)-[:R]->(b) CREATE (a)-[:S]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "two separate CreateClauses must never qualify as a single axis-A bridge, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn later_part_third_component_trips_prefix_ceiling() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-prefix-ceiling").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Codex's own counter-example for the prefix-ceiling bug: the bridging CREATE is in the
    // *first* part, where only two components (`a`, `b`) exist yet -- a single-pass, prefix-only
    // ceiling would admit it there and then. Only after every part has bound does a third,
    // unrelated component (`c`, introduced after the `WITH`) exist at all. The final whole-query
    // ceiling must still see all three and reject, proving connectivity is resolved only after the
    // whole query has been folded, never eagerly per part.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b) \
               WITH a, b MATCH (c:Person {key: a.key}) RETURN a, b, c";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a third component introduced only in a later part must still retroactively trip an \
         earlier part's whole-query ceiling, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn property_only_reference_does_not_count_as_bridge_touch() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-property-only-ref").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `a` is referenced only inside a fresh node's property *value* expression (`a.key`), never as
    // a `CreateClause` path endpoint -- axis A's invocation test inspects only `path.start`/step
    // node bindings, so this must never count as "touching" `a`'s component. With no qualifying
    // bridge, axis A never engages, and the statement fails for the ordinary reason (two
    // disjoint, carried-free components), not any axis-A path.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
               CREATE (x:Person {ref: a.key})-[:R]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a property-value-only reference to a node must never count as an axis-A structural \
         touch, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn parameter_positive_same_part_bridge_binds_through_axis_a_and_now_executes() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-parameter").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Axis A's admission test is purely structural (node-slot identity and provenance) -- it must
    // be indifferent to whether an anchor's own value came from a literal, a carried variable, or
    // (this case) a query parameter, which the binder defers resolving until execution.
    let src = "MATCH (a:Person {key: $x}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a parameter-anchored same-part bridge must bind through axis-A like any other");

    // Core-P6B sub-slice 3a, Story 5: this test's own name and original assertion predate Story 5,
    // which widens sub-slice 1c's `has_only_literal_props` to admit an inline statement parameter
    // exactly like an inline literal -- so this axis-A-admitted, parameter-anchored same-part bridge
    // now lowers to real `ApplySeek` execution, not the inert marker (see
    // `phase6c_slice1.rs::inline_parameter_bridge_is_promoted_to_applyseek` for the full plan-shape
    // and execution proof). This test's own remaining, still-accurate purpose is proving axis-A's own
    // *admission* is indifferent to the anchor's value-source kind (`bind_only` above); its physical
    // assertion is updated to match current, correct behavior rather than left stale.
    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "a parameter-anchored axis-A bridge now lowers to real ApplySeek execution (Story 5), got \
         {:?}",
        segment_scan_op(&physical)
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_both_value_anchored_admits_through_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-both-value-anchored").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Both sides of a cross-`WITH` bridge value-anchored via a shared carried scalar -- ADR-082
    // clause 5's admission is axis-B-status-independent regardless of which side of a `WITH` each
    // anchor lands on (clause 8).
    let src = "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}) WITH a, k MATCH (b:Person {key: k}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a cross-WITH bridge with both anchors value-anchored must bind through axis-A");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "a cross-WITH-admitted both-value-anchored bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_third_component_still_trips_ceiling() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-ceiling").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The whole-query ceiling Story 2 already proved is preserved unchanged for the newly-admitted
    // cross-`WITH` bridge shape: a third, unused component (`c`) anywhere in the statement still
    // takes the connectivity error, even though the bridge itself (`a`-`b`, split across a `WITH`) looks clean. `a`'s own
    // intermediate part is value-anchored via the carried scalar `k` specifically so *that* part
    // independently admits on its own -- isolating the assertion below to the exclusion-adjusted
    // whole-query ceiling in the *bridge's* part, not an unrelated per-part rejection of `a`'s own
    // component (round-1 review caught exactly this confound in an earlier draft).
    let src = "MATCH (c:Person {key: 3}) WITH c, 1 AS k \
               MATCH (a:Person {key: k}) WITH a, c \
               MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b) RETURN a, b, c";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "an unused third component must still trip the ceiling for a cross-WITH bridge, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_terminal_scope_projects_named_relationship_and_carried_scalar() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-terminal-scope").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Terminal scope for a cross-WITH-admitted part is unchanged from ordinary binding: the current
    // part's own anchors (`a`, carried in; `b`, matched here), the newly created **named**
    // relationship (`r`), and a carried scalar (`k`) the nearest preceding `WITH` forwarded all
    // remain in scope for the following `RETURN`. This proves the marker mechanism intercepts only
    // the *pattern* (routes it to `Unsupported` instead of `PatternScan`) and never disturbs the
    // ordinary scope/projection machinery, for every kind of name a terminal projection can name --
    // not just the two bare node anchors an earlier draft of this test checked.
    let src = "MATCH (a:Person {key: 1}) WITH a, 1 AS k MATCH (b:Person {key: 2}) \
               CREATE (a)-[r:R]->(b) RETURN a, b, r, k";
    let bound =
        bind_only(db, src).expect("every current-part and carried-forward name must project");
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a query statement");
    };
    let last = q.segments.last().expect("at least one segment");
    let projection = last
        .projection
        .as_ref()
        .expect("RETURN a, b, r, k must bind a projection");
    let names: Vec<&str> = projection
        .items
        .iter()
        .map(|i| match &i.expr.kind {
            ExprKind::Variable(n) => n.as_str(),
            _ => panic!("expected a bare variable RETURN item"),
        })
        .collect();
    assert_eq!(names, vec!["a", "b", "r", "k"]);

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_terminal_scope_projects_through_a_following_with() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-through-with").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The cross-WITH-admitted part is itself followed by another `WITH` (not a terminal `RETURN`) --
    // every name it introduces (the named relationship `r`) and every carried-forward name (`k`)
    // must re-project through that `WITH` exactly as ordinary binding already does, and remain
    // available to the statement's actual terminal `RETURN` one hop further on.
    let src = "MATCH (a:Person {key: 1}) WITH a, 1 AS k MATCH (b:Person {key: 2}) \
               CREATE (a)-[r:R]->(b) WITH a, b, r, k RETURN a, b, r, k";
    bind_only(db, src).expect(
        "names introduced by the cross-WITH-admitted part must re-project through a following WITH",
    );

    owned.close().unwrap();
}

#[test]
fn dropped_with_name_remains_undefined_after_cross_with_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-cross-with-dropped-name").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `k` is bound by the first `WITH` but the *second* `WITH` (a plain re-projection of `a` alone,
    // with no `MATCH` of its own) carries forward only `a`, dropping `k` -- exactly as for any
    // statement today (this ADR adds no new scope rule). The underlying bridge (`a`-`b`, exactly two
    // whole-query components) remains genuinely admissible on its own -- round-1 review's own point:
    // a dropped *entity* component would confound this assertion with an unrelated ceiling
    // rejection, so a dropped *scalar* isolates the scope rule specifically.
    let src = "MATCH (a:Person {key: 1}) WITH a, 1 AS k WITH a \
               MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b) RETURN k";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::UndefinedVariable { ref name, .. } if name == "k"),
        "a name dropped by an earlier WITH must remain undefined, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn direct_upstream_driving_component_excluded_from_ceiling() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-direct-exclusion").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082 clause 4's own first worked example: `d`'s pattern is never touched by the `CREATE`,
    // and both `a`'s and `b`'s value-anchor equalities directly read one of `d`'s own properties --
    // `d` is excluded from the ceiling entirely, leaving an *effective* total of two (not three),
    // so the bridge admits.
    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person {key: d.key}) MATCH (b:Person {key: d.age}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect(
        "a component read only as a direct upstream value-anchor source must be excluded \
                 from the ceiling",
    );

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the direct-exclusion-admitted bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn direct_upstream_driving_component_excluded_from_ceiling_comma_layout() {
    // Holistic slice-1 audit finding: the division's own contract claims the same admission answer
    // for a carried-vertex-property anchor across comma, chained-`MATCH`, and cross-`WITH` layouts,
    // but every existing carried-vertex-property (`d.key`/`d.age`) axis-A test used only the
    // chained-`MATCH` spelling (`MATCH (a...) MATCH (b...)`, this file's own
    // `direct_upstream_driving_component_excluded_from_ceiling` immediately above). This is the
    // identical shape, comma-separated instead: `bind_matches` folds chained and comma `MATCH`
    // clauses into the same `seg.pattern` (confirmed by this file's own
    // `same_part_chained_match_bridge_is_promoted_to_applyseek`), so the two must admit identically.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-direct-exclusion-comma").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person {key: d.key}), (b:Person {key: d.age}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect(
        "a comma-layout carried-vertex-property bridge must admit identically to the \
         chained-MATCH spelling",
    );

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the comma-layout direct-exclusion-admitted bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn direct_upstream_driving_component_excluded_from_ceiling_cross_with_layout() {
    // Holistic slice-1 audit finding (companion to the comma-layout test immediately above): the
    // same carried-vertex-property anchor pair, this time with `a` and `b` split across a further
    // `WITH` boundary rather than sharing one part -- the cross-`WITH` layout Story 3 admits.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-direct-exclusion-cross-with").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person {key: d.key}) WITH a, d \
               MATCH (b:Person {key: d.age}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect(
        "a cross-WITH-layout carried-vertex-property bridge must admit identically to the \
         chained-MATCH spelling",
    );

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the cross-WITH-layout direct-exclusion-admitted bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn direct_upstream_exclusion_survives_created_relationship_property_read() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-direct-exclusion-rel-prop").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082 clause 4(a): an incidental property-*value* read of `d` inside the created
    // relationship's own property map (`{age: d.age}`) is not "touching `d`'s pattern" and must
    // never revoke the exclusion.
    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person {key: d.key}) MATCH (b:Person {key: d.age}) \
               CREATE (a)-[:R {age: d.age}]->(b)";
    bind_only(db, src).expect(
        "an incidental relationship-property read of the excluded source must not revoke the exclusion",
    );

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the exclusion-admitted bridge must still lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn direct_upstream_exclusion_survives_terminal_projection_of_the_source() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-direct-exclusion-return").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082 clause 4(a): `d` also being legitimately projected by the terminal `RETURN` is simply
    // an unrelated use and must never revoke the exclusion either.
    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person {key: d.key}) MATCH (b:Person {key: d.age}) \
               CREATE (a)-[:R]->(b) RETURN d, a";
    bind_only(db, src)
        .expect("a terminal RETURN of the excluded source must not revoke the exclusion");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the exclusion-admitted bridge must still lower to the inert marker even with d projected"
    );

    owned.close().unwrap();
}

#[test]
fn direct_upstream_exclusion_via_where_clause_source() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-direct-exclusion-where").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The same direct-exclusion shape, spelled with each anchor's own top-level `WHERE` equality
    // instead of an inline property -- ADR-082 clause 1's two spellings are one semantic test, and
    // clause 4's exclusion must recognize both identically.
    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person) WHERE a.key = d.key MATCH (b:Person) WHERE b.key = d.age \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect(
        "a WHERE-clause-spelled direct source must be excluded identically to inline props",
    );

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the WHERE-spelled exclusion-admitted bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn self_referential_value_anchor_never_excludes_its_own_component() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-self-referential-exclusion").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `d` is re-matched with an inline property that reads its own already-carried self
    // (`MATCH (d) MATCH (d {key: d.key})`, a pre-existing, already-legal repeated-variable pattern
    // shape, unrelated to Story 4). ADR-082 clause 4(b) requires the reading component to be
    // *another* component -- `d` reading its own property is not upstream driving context for
    // anything else, so this must never exclude `d`'s own component. With `d` correctly still
    // counted, the whole-query total is three (`d`, `a`, `b`), so the otherwise-clean `a`-`b` bridge
    // still trips the ceiling.
    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (d {key: d.key}) \
               MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a component must never be excluded by reading its own property as its own source, \
         got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn one_node_with_two_direct_sources_excludes_both() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-two-direct-sources").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `a`'s inline property directly reads `d`'s key, and `a`'s own top-level `WHERE` equality
    // directly reads a *different* upstream node `e`'s age -- both `d` and `e` are pure driving
    // context for the single anchor `a`, and clause 4(b) does not cap how many such sources one
    // node may have. With both excluded, the whole-query effective total is two (`a`, `b`), so the
    // bridge admits. A version of this exclusion pass that stops at the first qualifying source
    // (an earlier draft's bug, caught in review) would leave `e` wrongly counted and reject. `e`'s
    // own introduction is itself value-anchored via `d` (rather than a bare comma-separated literal
    // alongside `d`) purely so `e`'s own part independently satisfies the *pre-existing*, unrelated
    // carried-free-part/value-anchor rule -- not part of what this test is checking.
    let src = "MATCH (d:Person {key: 1}) WITH d \
               MATCH (e:Person {key: d.key}) WITH d, e \
               MATCH (a:Person {key: d.key}) WHERE a.age = e.age \
               MATCH (b:Person {key: 99}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a node with two independently-qualifying direct sources must exclude both");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the two-source-excluded bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn create_origin_re_matched_node_never_anchors_an_exclusion() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-create-origin-anchor").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Round 2 review's own counter-example: `x` is `CREATE`-origin (its first binding is
    // `CREATE (x:Person)`, a fresh node with no relationship steps) and is re-matched later with an
    // inline property reading `d`. Because `x`'s provenance is `Create`, it was never folded into the
    // whole-query `MATCH`-origin component set at all -- `owning_component(x.slot)` is `None` -- so
    // `x` can never be the "anchoring" side of a clause-4(b) dependency (it isn't one of "the
    // components" clause 4 defines exclusion relative to). A version of the exclusion pass that
    // treated `None` as "vacuously different from every source" (an earlier draft's bug, caught in
    // review) would wrongly let `x`'s property read of `d` exclude `d`; the whole-query total must
    // still be three real components (`d`, `a`, `b`), tripping the ceiling.
    let src = "MATCH (d:Person {key: 1}) CREATE (x:Person) WITH d, x \
               MATCH (x {key: d.key}) \
               MATCH (a:Person {key: 2}), (b:Person {key: 3}) CREATE (a)-[:R]->(b)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a CREATE-origin node's own property reads must never anchor a clause-4 exclusion, \
         got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn touched_driving_component_is_never_excluded() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-touched-not-excluded").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `d` would otherwise qualify as a direct upstream exclusion (both `a` and `b` read its
    // properties), but a *different* CreateClause, in a later part, structurally touches `d` --
    // clause 4(a) is violated, so `d` must never be excluded, and the whole-query ceiling (three
    // real components) must still reject.
    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (a:Person {key: d.key}) MATCH (b:Person {key: d.age}) CREATE (a)-[:R]->(b) \
               WITH a, b, d \
               CREATE (d)-[:S]->(:Person)";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a component structurally touched by any CreateClause must never be excluded, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn derived_other_source_excludes_via_recursive_with_chain() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-excluded").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082 clause 4's own *second* worked example: `WITH d, d.age + 1 AS k` anchors `a`/`b`
    // through the *derived* `ScopeKind::Other` scalar `k`, not a direct read of `d`'s property. `k`'s
    // own defining expression (`d.age + 1`) was walked recursively when `k` was minted, recording
    // `{d}` as `k`'s source set -- so a later value-anchor equality reading `k` traces back through
    // it to `d`, excluding `d` from the ceiling exactly as the direct case does. The effective total
    // is two (`a`, `b`), so the bridge now admits.
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a WITH-derived (Other-scalar) source must be excluded via the recursive walk");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the recursively-excluded bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn multi_hop_with_derivation_chain_excludes_the_original_source() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-multi-hop-chain").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `k` derives from `d` (`WITH d, d.age + 1 AS k`); a *second*, separate `WITH` then derives `m`
    // from `k` alone (`WITH k, k + 1 AS m`, which drops `d`'s own name from scope entirely). `m`'s
    // source set was recorded, when `m` was minted, by expanding through `k`'s own already-recorded
    // `{d}` -- so a value-anchor equality reading `m`, two `WITH` hops removed from `d`'s own name,
    // still traces back to `d` and excludes it, even though `d` is no longer nameable at all by the
    // time the anchor is written.
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               WITH k, k + 1 AS m \
               MATCH (a:Person {key: m}) MATCH (b:Person {key: m}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a source two WITH hops removed must still be excluded via the recursive chain");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the multi-hop-excluded bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn bare_variable_rename_preserves_source_identity_through_the_chain() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-rename-preserves-identity").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `WITH d AS x` is a bare-variable rename/pass-through -- `x` is `d`'s own `Slot`, not a new one
    // (`bind_with_clause`'s existing, pre-Story-5 rule), so `x.age` as a value-anchor source must
    // behave identically to reading `d.age` directly: it excludes the same component.
    let src = "MATCH (d:Person {key: 3}) WITH d AS x \
               MATCH (a:Person {key: x.age}) MATCH (b:Person {key: x.age}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a bare-variable rename must exclude its source identically to the original name");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the rename-preserved-identity bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn value_anchor_source_walk_recurses_into_function_call_arguments() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-function-call-recursion").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082 clause 4's own framing: "not an enumeration of specific operator shapes" -- a
    // `FunctionCall`'s arguments are walked exactly like a `Binary` operand. `coalesce(d.age, 0)`
    // must read `{d}` identically to `d.age` alone.
    let src = "MATCH (d:Person {key: 3}) WITH d, coalesce(d.age, 0) AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, src)
        .expect("a FunctionCall-wrapped source must be excluded via the recursive walk");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the function-call-derived-excluded bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn clause_six_stays_conservative_for_derived_no_bridge_siblings() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-clause-six-conservative").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082's explicit instruction: even though dependency information now exists, two
    // independently value-anchored, no-bridge siblings must still reject when axis A never engages
    // -- Story 5 must not invent the unresolved sibling-versus-derived-chain exception the ADR itself
    // leaves open. `j` and `k` are both *derived* from `d` (not direct reads), but with no
    // `CreateClause` at all, axis A is `NotInvoked` for the only relevant part -- `bind_query`'s own
    // `any_bridge` check (round-1 review's own finding: an earlier draft called
    // `compute_axis_a_excluded_components` unconditionally, which computed real work even though its
    // result was never consulted) never finds a `Bridge` anywhere, so the exclusion pass isn't even
    // computed, let alone consulted -- the existing, unmodified clause-6 cap fires for the same
    // reason it always has.
    let src = "MATCH (d:Person {key: 1}) WITH d, d.age AS j, d.key AS k \
               MATCH (a:Person {key: j}) MATCH (b:Person {key: k}) RETURN a, b";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "two derived-source siblings without a bridge must still reject, got {err:?}"
    );

    owned.close().unwrap();
}

// ============================================================================================
// Story 5's own final-matrix obligation: the recursively-derived-exclusion admission class,
// exercised across syntax layouts, mixed anchor status, terminal scope, and the identical
// executor/explain/profile/no-mutation guarantees Stories 1-4 already proved for their own
// admission classes -- round-1 review's own finding that these must be proven for *this* class
// specifically, not assumed from what earlier stories already covered for other classes.
// ============================================================================================

#[test]
fn derived_source_comma_layout_admits_through_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-comma").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}), (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a comma-separated derived-source bridge must admit");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the comma-layout derived-excluded bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn derived_source_with_separated_layout_admits_through_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-with-separated").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The derived source (`k`, from `d`) and the cross-`WITH` bridge form (Story 3) compose: `a` and
    // `b` are split across an additional `WITH`, and both anchor via the same recursively-derived
    // scalar.
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) WITH a, k \
               MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a WITH-separated derived-source bridge must admit");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the WITH-separated derived-excluded bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn derived_source_mixed_with_literal_anchor_admits_through_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-mixed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `a` anchors via the derived scalar `k`; `b` anchors via a plain literal -- mixed status,
    // mirroring Story 2's own `mixed_anchor_status_bridge_binds_through_marker` but for a
    // recursively-derived (not direct) source.
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: 99}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a mixed derived/literal-anchor bridge must admit");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "the mixed derived/literal-anchor bridge must lower to the inert marker"
    );

    owned.close().unwrap();
}

#[test]
fn derived_source_terminal_scope_projects_current_part_bindings() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-terminal-scope").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // The derived-exclusion-admitted part's own terminal scope is unchanged from ordinary binding:
    // both current-part anchors, the excluded source `d`, and the derived scalar `k` itself all
    // remain in scope for the terminal `RETURN`.
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b) \
               RETURN a, b, d, k";
    let bound = bind_only(db, src)
        .expect("current-part, excluded-source, and derived-scalar names must project");
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a query statement");
    };
    let last = q.segments.last().expect("at least one segment");
    let projection = last
        .projection
        .as_ref()
        .expect("RETURN a, b, d, k must bind a projection");
    let names: Vec<&str> = projection
        .items
        .iter()
        .map(|i| match &i.expr.kind {
            ExprKind::Variable(n) => n.as_str(),
            _ => panic!("expected a bare variable RETURN item"),
        })
        .collect();
    assert_eq!(names, vec!["a", "b", "d", "k"]);

    owned.close().unwrap();
}

#[test]
fn derived_source_dropped_name_remains_undefined() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-dropped-name").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // A second `WITH` (`WITH k`, carrying forward only `k`) drops `d`'s own name from scope, even
    // though `d`'s `Slot` remains recorded inside `k`'s already-computed source set (proven
    // separately by `multi_hop_with_derivation_chain_excludes_the_original_source`) -- the two facts
    // are independent: losing the *name* `d` for projection purposes never touches the *slot*-keyed
    // exclusion bookkeeping.
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k WITH k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b) RETURN d";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::UndefinedVariable { ref name, .. } if name == "d"),
        "a name dropped by an earlier WITH must remain undefined, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn derived_source_explain_renders_unsupported_marker() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-explain").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    let (physical, _) = plan(db, src);
    let doc = render_plan(&physical);
    let rendered = format!("{doc:?}");
    assert!(
        rendered.contains("Unsupported"),
        "EXPLAIN must render the marker node for a derived-exclusion-admitted bridge, got {rendered}"
    );

    owned.close().unwrap();
}

#[test]
fn derived_source_profile_reports_failed_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-profile").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    let outcome = run_profile(db, src);
    match outcome {
        ProfileOutcome::Failed(ExecError::MissingIndex(_)) => {}
        other => panic!("expected ProfileOutcome::Failed(MissingIndex), got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn derived_source_prevents_any_mutation_and_reports_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("axis-a-derived-no-mutation").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Seed real, matching data first -- otherwise `d`, `a`, and `b` could never resolve to anything
    // at all, and this test would prove nothing about refusal actually preventing a mutation that
    // would otherwise have happened (round-2 review's own finding against an earlier, seedless
    // draft). `d.age` (10) + 1 = 11, matching the single seeded key=11 node both `a` and `b` bind to.
    let seed = "CREATE (:Person {key: 3, age: 10}), (:Person {key: 11})";
    run_write_and_commit(db, seed).expect("seed must commit");
    let precondition = run(db, "MATCH (p:Person {key: 11}) RETURN p")
        .expect("a plain literal-anchored read must execute");
    assert_eq!(
        precondition.rows.len(),
        1,
        "the seeded key=11 node must be independently matchable before the refused statement runs"
    );

    // The bridging `CREATE` itself is the admitted-but-unsupported component here -- it must never
    // run, leaving no durable `:R` edge after reopen, and must be classified as `unsupported`
    // through both the public `ErrorCode` and the query-log event (the *logged* production seam,
    // not the plain one), exactly like every other admission class this marker already covers
    // (mirrors `unsupported_marker_takes_precedence_over_unknown_name`'s own `ErrorCode` assertion
    // and `phase4_querylog.rs`'s own event-classification pattern).
    let src = "MATCH (d:Person {key: 3}) WITH d, d.age + 1 AS k \
               MATCH (a:Person {key: k}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    // Scoped so the `StoreCatalog`'s own internal `'static` snapshot (an `Arc<DatabaseInner>`
    // clone) drops immediately, not at the end of this function: left un-scoped, it would still
    // be alive past `drop(db)` below and make the subsequent `Database::open(&path)` fail with
    // `DatabaseBusy` (the advisory `PathLock` is held by every live clone of the same
    // `Arc<DatabaseInner>`, not just the `Database` binding itself) -- see
    // `phase6d_slice1.rs::many_to_many_bridge_commits_atomically_and_survives_reopen`'s identical
    // scoping for the same hazard.
    let seeded = {
        let catalog = db.catalog().unwrap();
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok")
    };
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    let mut result = None;
    let events = capture(|| {
        result = Some(execute_write_and_commit_logged(
            src,
            &physical,
            &scopes,
            w,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
            QueryLogCtx::default(),
            None,
            None,
        ));
    });
    let result = result.unwrap();
    assert!(
        matches!(result, Err(ExecError::MissingIndex(_))),
        "a derived-exclusion-admitted bridge must never mutate, got {result:?}"
    );
    assert_eq!(
        result.unwrap_err().code(),
        grax_core::ErrorCode::UnsupportedStatement,
        "must map to the existing UnsupportedStatement public code, not a new taxonomy"
    );
    assert_eq!(
        events.len(),
        1,
        "expected exactly one query-log event, got {events:?}"
    );
    assert_eq!(
        events[0].get("error_kind").map(String::as_str),
        Some("missing_index"),
        "the query log must classify this as a missing index, got {:?}",
        events[0]
    );
    drop(owned);

    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let db2 = reopened.handle();
    let check_src = "MATCH (x)-[:R]->(y) RETURN x";
    let after_reopen =
        run(db2, check_src).expect("a plain relationship-existence read must execute");
    assert_eq!(
        after_reopen.rows.len(),
        0,
        "no edge from the aborted derived-exclusion-admitted statement may be observable after reopen"
    );

    reopened.close().unwrap();
}
