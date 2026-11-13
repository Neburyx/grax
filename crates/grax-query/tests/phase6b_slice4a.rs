//! Core-P6B Slice 4, sub-slice 4a, Pass 2 gate (Stories 2, 2b, 3): `UNWIND`'s exact bind-time
//! admission contract (ADR-083) and the total, inert `ApplyUnwind` plan shape (ADR-078/082/083),
//! identified by `cap.a4.unwind.subset` and `cap.a4.plan_shape.unwind_generator`.
//! Story 1 (parser admission, `phase4_snap.rs`) already proved `UNWIND` parses at both reserved
//! positions; this file proves the *bound*/*logical*/*physical*/*executed* consequences: the two
//! admitted source shapes and their provenance-preserving aliases bind into a real
//! `BoundApplyUnwind`; every other shape returns `BindError::UnsupportedUnwindSource`; a
//! conflicting output name reuses `VariableAlreadyBound`; and a missing admitted source parameter
//! pre-validates as `ExecError::UnknownParameter` (`cap.a4.unwind.subset` and
//! `cap.a4.plan_shape.unwind_generator`).
//!
//! **Sub-slice 4b Pass 6 flipped the execution premise this file was originally written against.**
//! 4a owned admission and plan shape only, so its execution-level tests asserted the blanket
//! `ExecError::Unsupported` boundary. That boundary is gone: the generator executes. Those tests
//! keep their original scenarios -- present parameter, `UNWIND`-led write, `PROFILE`, and a
//! coexisting provably-empty pattern -- and now assert the real executed result instead, so the
//! coverage 4a established survives the flip rather than being deleted with it
//! (`cap.a4.unwind.subset` and `cap.a4.plan_shape.unwind_generator`). What remains
//! on the **value-anchor marker** path is identified by
//! `cap.a3.plan_shape.value_anchored_seeding`; those three tests remain the regression pin proving
//! the flip did not alter that marker-routed shape.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{ErrorCode, MemoryGovernor, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile, execute_write_and_commit, lower_physical,
    lower_statement, parse_statement, push_down_filters, render_plan, select_seed_and_order,
    BindError, BoundParsedStatement, BoundStatement, ExecError, LogicalPlan, LogicalStatement,
    PhysicalOp, PhysicalParsedStatement, PhysicalPlan, PhysicalStatement, ProfileOutcome,
    ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_reltype("R").unwrap();
    w.intern_propkey("key").unwrap();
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
/// the physical statement plus the scopes `execute`/`execute_profile` need — mirrors
/// `phase6b_slice1.rs`'s own `plan` helper exactly (no shared test-support module exists between
/// this crate's phase test files).
fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let bound = bind_only(db, src).expect("must bind");
    let catalog = db.catalog().unwrap();
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    (physical, scopes)
}

fn run_with_params(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn run_profile_with_params(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> ProfileOutcome {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute_profile(
        &physical,
        &scopes,
        &topo,
        &catalog,
        params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

/// Plans and executes `src` as a **write** statement against a fresh `WriteTxn`, committing only on
/// success — mirrors `phase6b_slice1.rs`'s own `run_write_and_commit`.
fn run_write_and_commit_with_params(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let catalog = db.catalog().unwrap();
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        params,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
}

fn params(entries: &[(&str, Value)]) -> HashMap<String, Value> {
    entries
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

// ============================================================================================
// Story 2: exact source shape, provenance, slot, and error binding (ADR-083).
// ============================================================================================

fn only_bound_query(bound: &BoundParsedStatement) -> &grax_query::BoundQuery {
    match &bound.statement {
        BoundStatement::Query(q) => q,
        other => panic!("expected a Query statement, got {other:?}"),
    }
}

#[test]
fn leading_bare_parameter_source_binds_a_real_apply_unwind() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("leading-param").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let bound = bind_only(db, "UNWIND $rows AS r RETURN r").expect("must bind");
    let q = only_bound_query(&bound);
    let seg = q.segments.last().expect("at least one segment");
    let unwind = seg.unwind.as_ref().expect("leading UNWIND must bind");
    assert_eq!(unwind.name, "r");
    assert!(
        matches!(unwind.source.kind, grax_query::ExprKind::Parameter(ref n) if n == "rows"),
        "source must be retained as the bare parameter expression, got {:?}",
        unwind.source.kind
    );
    assert!(
        seg.scope.contains_key("r"),
        "r must be visible in this part's own scope for downstream RETURN"
    );
    assert_eq!(seg.scope.get("r"), Some(&unwind.slot));
    // A fresh `Binder` starts `next_slot` at 0, and a leading `UNWIND` with nothing preceding it
    // (no MATCH, no WITH) is the very first thing that ever calls `fresh_slot()` for this
    // statement -- `r`'s own slot is therefore deterministically `Slot(0)`, a real, checkable proof
    // that a genuinely fresh slot was allocated (never accidentally reusing/aliasing an existing
    // one), even though `ScopeKind` itself (confirming `Other`, not `Node`/`Edge`) is a private
    // bind.rs-internal type this external test cannot name directly.
    assert_eq!(
        unwind.slot,
        Slot(0),
        "a leading UNWIND's slot must be the first one ever allocated"
    );

    owned.close().unwrap();
}

#[test]
fn post_with_property_source_over_an_unwind_origin_variable_binds() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("post-with-property").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let bound = bind_only(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS item RETURN item",
    )
    .expect("must bind");
    let q = only_bound_query(&bound);
    let unwind = q
        .segments
        .last()
        .and_then(|s| s.unwind.as_ref())
        .expect("nested UNWIND must bind");
    assert_eq!(unwind.name, "item");
    assert!(matches!(
        unwind.source.kind,
        grax_query::ExprKind::PropertyAccess(_, ref k) if k == "items"
    ));

    owned.close().unwrap();
}

#[test]
fn bare_variable_pass_through_and_rename_preserve_provenance_across_multiple_with_hops() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("pass-through-rename").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // `WITH r AS x` renames but keeps the identical slot; a second `WITH x AS y` hops again before
    // the property-source form is used -- provenance must survive both hops.
    let bound = bind_only(
        db,
        "UNWIND $rows AS r WITH r AS x WITH x AS y UNWIND y.items AS item RETURN item",
    )
    .expect("provenance must survive multiple bare-variable rename hops");
    let q = only_bound_query(&bound);
    let unwind = q
        .segments
        .last()
        .and_then(|s| s.unwind.as_ref())
        .expect("nested UNWIND must bind");
    assert_eq!(unwind.name, "item");

    owned.close().unwrap();
}

#[test]
fn computed_projection_allocates_a_new_slot_and_loses_unwind_origin() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("computed-loses-origin").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // `WITH r.x AS y` is a *computed* projection (not a bare variable), so `y` is a fresh slot with
    // no UNWIND-origin -- using it as the next UNWIND's source must be rejected.
    let err = bind_only(
        db,
        "UNWIND $rows AS r WITH r.x AS y UNWIND y.items AS item RETURN item",
    )
    .expect_err("a computed projection must not preserve UNWIND-origin provenance");
    match err {
        BindError::UnsupportedUnwindSource { span } => {
            assert_eq!(
                (span.start, span.end),
                (39, 46),
                "exact source span mismatch"
            );
        }
        other => panic!("expected UnsupportedUnwindSource, got {other:?}"),
    }

    owned.close().unwrap();
}

/// Every ADR-083-excluded source shape, each asserted as `UnsupportedUnwindSource` with the
/// source expression's own exact span.
#[test]
fn every_excluded_source_shape_is_rejected_under_the_exact_contract() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("excluded-shapes").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_propkey("tags").unwrap();
        w.commit().unwrap();
    }

    let cases: &[(&str, std::ops::Range<usize>)] = &[
        // A bare literal.
        ("UNWIND 5 AS x RETURN x", 7..8),
        // A list literal.
        ("UNWIND [$a,$b] AS x RETURN x", 7..14),
        // A bare carried variable -- even one that IS UNWIND-origin, ADR-083 never admits a bare
        // variable alone as the whole source.
        ("UNWIND $rows AS r WITH r UNWIND r AS x RETURN x", 32..33),
        // A deeper property chain: `r.a.b`'s own base is itself a PropertyAccess, not a bare
        // Variable.
        (
            "UNWIND $rows AS r WITH r UNWIND r.a.b AS x RETURN x",
            32..37,
        ),
        // An arbitrary carried vertex property -- `n` is a MATCH node, never UNWIND-origin.
        ("MATCH (n) WITH n UNWIND n.tags AS t RETURN t", 24..30),
        // Property access rooted in a non-`Variable` base at all (not just a deeper chain) -- a
        // bare `Parameter` base.
        ("UNWIND $a.x AS y RETURN y", 7..11),
        // A label test.
        (
            "UNWIND $rows AS r WITH r UNWIND r:Foo AS x RETURN x",
            32..37,
        ),
        // A function call.
        ("UNWIND coalesce($a,$b) AS x RETURN x", 7..22),
        // A unary expression.
        ("UNWIND -$a AS x RETURN x", 7..10),
        // A binary expression.
        ("UNWIND $a + $b AS x RETURN x", 7..14),
        // `IS NULL`.
        ("UNWIND $a IS NULL AS x RETURN x", 7..17),
        // `IN`.
        ("UNWIND $a IN [$b] AS x RETURN x", 7..17),
    ];
    for (src, span) in cases {
        let err = bind_only(db, src).unwrap_err();
        match err {
            BindError::UnsupportedUnwindSource { span: got } => {
                assert_eq!(
                    (got.start, got.end),
                    (span.start, span.end),
                    "case `{src}`: exact source span mismatch"
                );
            }
            other => panic!("case `{src}`: expected UnsupportedUnwindSource, got {other:?}"),
        }
    }

    owned.close().unwrap();
}

/// `ExprKind::Wildcard` is ADR-083's own explicitly-named excluded shape, but no `UNWIND` source
/// position the parser reaches can ever produce a bare `Wildcard` (`count(*)`'s own argument is
/// the only place the grammar admits one) — proving its rejection therefore requires bypassing the
/// parser and hand-mutating an otherwise-valid `UnwindClause.source` (every field is `pub`).
#[test]
fn wildcard_source_is_rejected_even_though_the_parser_can_never_produce_it() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("wildcard-source").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    {
        let mut parsed = parse_statement("UNWIND $rows AS x RETURN x").expect("must parse");
        let grax_query::Statement::Query(q) = &mut parsed.statement else {
            panic!("fixture is a Query statement")
        };
        let unwind = q.unwind.as_mut().expect("fixture has a leading UNWIND");
        let original_span = unwind.source.span;
        unwind.source = grax_query::Expr {
            kind: grax_query::ExprKind::Wildcard,
            span: original_span,
        };

        let catalog = db.catalog().unwrap();
        let err = bind_statement(&parsed, &catalog).expect_err("Wildcard must be rejected");
        match err {
            BindError::UnsupportedUnwindSource { span } => {
                assert_eq!(
                    (span.start, span.end),
                    (original_span.start, original_span.end)
                );
            }
            other => panic!("expected UnsupportedUnwindSource, got {other:?}"),
        }
    }
    owned.close().unwrap();
}

/// Parsing `$rows[0]` as an `UNWIND` source returns the ordinary structural parse error before
/// binding. Consequently this input never reaches `BindError::UnsupportedUnwindSource`; the parser
/// constructs no list-index expression for the binder (`crates/grax-query/src/ast.rs`).
#[test]
fn list_index_syntax_does_not_exist_and_is_rejected_structurally_before_binding() {
    let err = parse_statement("UNWIND $rows[0] AS x RETURN x").unwrap_err();
    assert!(
        !matches!(err, grax_query::ParseError::UnsupportedClause { .. }),
        "must be an ordinary structural parse error, not a recognized-but-unsupported clause, got \
         {err:?}"
    );
}

#[test]
fn undefined_property_access_base_surfaces_undefined_variable_not_unsupported_source() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("undefined-base").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let err = bind_only(db, "UNWIND undefined_var.x AS y RETURN y").unwrap_err();
    match err {
        BindError::UndefinedVariable { name, .. } => assert_eq!(name, "undefined_var"),
        other => panic!("expected UndefinedVariable, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn conflicting_output_name_reuses_variable_already_bound() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("name-conflict").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // `r` must be carried in from an earlier `WITH` boundary -- UNWIND is only ever legal as a
    // segment's own opening clause, so it can never sit after a same-segment `MATCH` that could
    // otherwise introduce the conflicting name first.
    let err = bind_only(db, "MATCH (r) WITH r UNWIND $rows AS r RETURN r").unwrap_err();
    match err {
        BindError::VariableAlreadyBound { name, span } => {
            assert_eq!(name, "r");
            // The introduced name's own span (`r` in `AS r`), not the whole clause.
            assert_eq!((span.start, span.end), (33, 34));
        }
        other => panic!("expected VariableAlreadyBound, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn unsupported_unwind_source_classifies_as_unsupported_statement() {
    let err = BindError::UnsupportedUnwindSource {
        span: grax_query::Span::new(0, 1),
    };
    assert_eq!(err.code(), ErrorCode::UnsupportedStatement);
}

// ============================================================================================
// Story 3: total inert linear `ApplyUnwind` plan (ADR-078/082/083, R09/R12/R13's own deferral).
// ============================================================================================

/// The final segment's own leaf `Scan` op, descending through whatever `Selection`/`Projection`/
/// etc. wraps it — mirrors `phase6b_slice1.rs`'s own `segment_scan_op`.
fn top_level_scan_op(physical: &PhysicalParsedStatement) -> &PhysicalOp {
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
        panic!("expected a Query statement")
    };
    descend(q.segments.last().expect("at least one segment"))
}

#[test]
fn leading_unwind_lowers_to_a_top_level_apply_unwind_with_no_driving_child() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("leading-shape").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let (physical, _scopes) = plan(db, "UNWIND $rows AS r RETURN r");
    match top_level_scan_op(&physical) {
        PhysicalOp::ApplyUnwind { child, .. } => {
            assert!(
                child.is_none(),
                "a leading generator must have no driving child"
            );
        }
        other => panic!("expected ApplyUnwind, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn post_with_unwind_lowers_to_apply_unwind_with_exactly_one_driving_child() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("post-with-shape").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let (physical, _scopes) = plan(db, "MATCH (a) WITH a UNWIND $rows AS r RETURN a, r");
    match top_level_scan_op(&physical) {
        PhysicalOp::ApplyUnwind { child, .. } => {
            let child = child
                .as_deref()
                .expect("a post-WITH generator must have a driving child");
            assert!(
                matches!(child, PhysicalOp::Unit { .. }),
                "with no unrelated same-segment pattern, the driving child must be the ordinary \
                 Unit idiom, got {child:?}"
            );
        }
        other => panic!("expected ApplyUnwind, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn post_with_unwind_combined_with_an_unrelated_same_segment_pattern_never_panics_and_preserves_it()
{
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("combined-pattern").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_reltype("R").unwrap();
        w.commit().unwrap();
    }

    // `a`'s own pattern connects via its carried vertex identity, unrelated to `r`. The generator
    // must nest *inside* the pattern's own operators (as `Expand`'s own child), never wrap them
    // from outside: `Expand`'s own inline filters must be able to read `r`'s already-bound value,
    // which requires the generator's row to exist *before* `Expand` runs, never after (Codex
    // round-1 review, findings 1/2 -- this must not panic and must not silently drop the real
    // `Expand`, and must get the nesting direction right).
    let (physical, _scopes) = plan(
        db,
        "MATCH (a) WITH a UNWIND $rows AS r MATCH (a)-[:R]->(b) RETURN a, b, r",
    );
    match top_level_scan_op(&physical) {
        PhysicalOp::Expand { child, .. } => match child.as_ref() {
            PhysicalOp::ApplyUnwind { child, .. } => {
                let child = child
                    .as_deref()
                    .expect("a post-WITH generator has a driving child");
                assert!(
                    matches!(child, PhysicalOp::Unit { .. }),
                    "the generator's own driving child must be the ordinary Unit idiom, got \
                     {child:?}"
                );
            }
            other => panic!("expected the generator nested inside Expand, got {other:?}"),
        },
        other => panic!("expected the real pattern (Expand) as the outer node, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn post_with_unwind_feeding_a_carried_patterns_own_inline_filter_never_panics() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("combined-filter-reads-r").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_reltype("R").unwrap();
        w.intern_propkey("x").unwrap();
        w.commit().unwrap();
    }

    // `b`'s own inline filter `{x: r}` reads the just-unwound `r` -- this only produces a correct
    // plan (and must not panic) if the generator sits *before* (inside) the `Expand` that carries
    // this filter, exactly the shape the previous test's own nesting-direction fix establishes.
    let (physical, _scopes) = plan(
        db,
        "MATCH (a) WITH a UNWIND $rows AS r MATCH (a)-[:R]->(b {x: r}) RETURN a, b",
    );
    match top_level_scan_op(&physical) {
        PhysicalOp::Expand {
            child,
            to_prop_filters,
            ..
        } => {
            assert_eq!(
                to_prop_filters.len(),
                1,
                "b's own inline filter reading r must survive"
            );
            assert!(
                matches!(child.as_ref(), PhysicalOp::ApplyUnwind { .. }),
                "the generator must be Expand's own child, got {child:?}"
            );
        }
        other => panic!("expected Expand as the outer node, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn explain_renders_a_real_apply_unwind_leaf_never_a_scan_or_seek_substitute() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("explain-leading").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let (physical, _scopes) = plan(db, "UNWIND $rows AS r RETURN r");
    let doc = render_plan(&physical);
    let root = doc.segments.last().expect("at least one segment");
    // `RETURN` projects on top, so the ApplyUnwind leaf is the Projection's own child.
    assert_eq!(root.name, "Projection");
    let leaf = root.children.first().expect("Projection has one child");
    assert_eq!(leaf.name, "ApplyUnwind");
    assert!(
        leaf.children.is_empty(),
        "a leading generator renders no child node"
    );
    // A leading UNWIND's own slot is deterministically `Slot(0)` (the very first allocation for
    // this statement -- see `leading_bare_parameter_source_binds_a_real_apply_unwind`'s own doc).
    // Sub-slice 4c deliberately replaces the raw source `Debug` rendering with an allowlisted shape
    // and stable capability references, so the parameter name never enters the public plan.
    let args: std::collections::HashMap<&str, &str> = leaf
        .args
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(args.get("slot").copied(), Some("Slot(0)"));
    assert_eq!(args.get("source_shape").copied(), Some("parameter"));
    assert_eq!(
        args.get("capability_refs").copied(),
        Some("cap.a4.unwind.subset,cap.a4.unwind.limits,cap.a4.plan_shape.unwind_generator")
    );
    assert!(!format!("{doc}").contains("$rows"));

    owned.close().unwrap();
}

#[test]
fn explain_renders_the_post_with_form_as_one_linear_plan_with_no_second_branch() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("explain-post-with").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let (physical, _scopes) = plan(db, "MATCH (a) WITH a UNWIND $rows AS r RETURN a, r");
    let doc = render_plan(&physical);
    let root = doc.segments.last().expect("at least one segment");
    assert_eq!(root.name, "Projection");
    let leaf = root.children.first().expect("Projection has one child");
    assert_eq!(leaf.name, "ApplyUnwind");
    assert_eq!(
        leaf.children.len(),
        1,
        "exactly one driving child, no second branch"
    );
    assert_eq!(leaf.children[0].name, "Unit");

    owned.close().unwrap();
}

#[test]
fn plan_never_replaces_the_generator_with_pattern_scan_or_unit() {
    fn contains_apply_unwind(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::ApplyUnwind { .. } => true,
            // A pure (no same-segment pattern) generator is carried on `PatternGraphPlan::driving`,
            // never as a top-level `ApplyUnwind` leaf -- see `crate::logical::lower_segment`.
            LogicalPlan::PatternScan(graph) => graph.driving.is_some(),
            LogicalPlan::Unsupported { driving, .. } => driving.is_some(),
            LogicalPlan::ApplySeek { .. } => false,
            LogicalPlan::Selection { input, .. }
            | LogicalPlan::Projection { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::OrderBy { input, .. }
            | LogicalPlan::Skip { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Create { input, .. }
            | LogicalPlan::SetProp { input, .. }
            | LogicalPlan::Remove { input, .. }
            | LogicalPlan::Delete { input, .. } => contains_apply_unwind(input),
        }
    }

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("logical-shape").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let bound = bind_only(db, "UNWIND $rows AS r CREATE (n {x: r}) RETURN r").expect("must bind");
    let logical = lower_statement(&bound);
    let LogicalStatement::Query(q) = &logical.statement else {
        panic!("fixture is a Query statement")
    };
    let last = q.segments.last().expect("at least one segment");
    assert!(
        contains_apply_unwind(last),
        "a write clause and a projection wrapping the generator must never displace it"
    );

    owned.close().unwrap();
}

#[test]
fn missing_admitted_source_parameter_prevalidates_as_unknown_parameter_before_any_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("missing-param").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let err = run_with_params(db, "UNWIND $rows AS r RETURN r", &HashMap::new()).unwrap_err();
    match err {
        ExecError::UnknownParameter(name) => assert_eq!(name, "rows"),
        other => panic!("expected UnknownParameter, got {other:?}"),
    }

    owned.close().unwrap();
}

/// Was `present_parameter_still_refuses_via_unsupported_before_any_row` until sub-slice 4b Pass 6
/// activated the compiler arm (see the file header). Same scenario, real result.
#[test]
fn a_present_parameter_source_executes_and_emits_one_row_per_item_in_order() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("present-param-read").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let p = params(&[("rows", Value::List(vec![Value::Int(1), Value::Int(2)]))]);
    let rs = run_with_params(db, "UNWIND $rows AS r RETURN r", &p).expect("must execute");
    assert_eq!(rs.columns, vec!["r".to_string()]);
    assert_eq!(rs.rows.len(), 2);
    assert!(matches!(rs.rows[0][0], ResultCell::Value(Value::Int(1))));
    assert!(matches!(rs.rows[1][0], ResultCell::Value(Value::Int(2))));

    owned.close().unwrap();
}

/// Was `unwind_led_write_refuses_via_unsupported_and_leaves_storage_unchanged` until sub-slice 4b
/// Pass 6 activated the compiler arm (see the file header). Same scenario, real writes: one node
/// per generated row, which is also the first end-to-end proof that the generator sits beneath the
/// eager write frontier rather than feeding its own scan.
#[test]
fn an_unwind_led_write_executes_and_creates_one_node_per_generated_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("write-refused").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_propkey("x").unwrap();
        w.commit().unwrap();
    }

    let before = db.node_count().unwrap();

    let p = params(&[(
        "rows",
        Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
    )]);
    run_write_and_commit_with_params(db, "UNWIND $rows AS r CREATE (n {x: r})", &p)
        .expect("must execute and commit");

    let after = db.node_count().unwrap();
    assert_eq!(
        after,
        before + 3,
        "an UNWIND-led write must create exactly one node per generated row"
    );

    owned.close().unwrap();
}

/// Was `profile_with_present_parameters_produces_failed_unsupported_without_pulling_rows` until
/// sub-slice 4b Pass 6 activated the compiler arm (see the file header). Same scenario, now a
/// completed profile. The generator's own attribution is asserted in depth by this sub-slice's
/// Story 15 tests (`phase6b_slice4b_live.rs`); here it is only proven to reach `Complete`.
#[test]
fn profile_with_present_parameters_completes_instead_of_failing() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("profile-failed").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let p = params(&[("rows", Value::List(vec![Value::Int(1)]))]);
    let outcome = run_profile_with_params(db, "UNWIND $rows AS r RETURN r", &p);
    match outcome {
        ProfileOutcome::Complete { result, .. } => assert_eq!(result.rows.len(), 1),
        other => panic!("expected Complete, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn a_segment_that_would_otherwise_qualify_for_applyseek_stays_marker_backed_when_it_also_opens_with_unwind(
) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("applyseek-unwind-mutex").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // ADR-082's own cross-`WITH` worked example (`phase6b_slice1.rs::cross_with_bridge_is_promoted_to_applyseek`)
    // would otherwise promote to a real, executing `ApplySeek` -- adding this segment's own opening
    // `UNWIND` must keep it `Unsupported` instead: `ApplySeek`'s own seek machinery never routes
    // through `crate::physical::lower_pattern`'s generic walk, so it has no seam this pass can
    // safely thread a driving generator through (see `crate::logical::classify_uncorrelated_literal_bridge`'s
    // own guard). Staying marker-backed keeps `r`'s own slot/source reachable by `max_slot_op`/
    // `collect_params_op` instead of a real `ApplySeek` execution silently never populating it.
    let src = "MATCH (a:Person {key: 1}) WITH a UNWIND $rows AS r MATCH (b:Person {key: 2}) \
         CREATE (a)-[:R]->(b) RETURN a, b, r";
    bind_only(db, src)
        .expect("must still bind through axis-A, unaffected by the coexisting UNWIND");

    let p = params(&[("rows", Value::List(vec![Value::Int(1)]))]);
    let err = run_write_and_commit_with_params(db, src, &p).unwrap_err();
    match err {
        ExecError::Unsupported(_) => {}
        other => panic!("expected Unsupported (never a real ApplySeek execution), got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn leading_unwind_combined_with_a_value_anchored_marker_has_no_driving_child() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("leading-marker-shape").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // `a`'s own component connects to carried scope only *by value* (`a.key = r`, ADR-078's
    // value-anchor amendment) -- axis B's own connectivity rule forces this through the
    // `Unsupported` marker, never a plain `PatternScan`, per this pass's own leading-segment proof.
    // Regression for Codex round-1 review finding 1: `Unsupported`'s own `child` must carry the
    // generator without repurposing *its* `child` (which must stay exactly `None` here, since this
    // is the query's absolute first segment).
    let src = "UNWIND $rows AS r MATCH (a:Person) WHERE a.key = r RETURN a, r";
    bind_only(db, src).expect("a leading UNWIND row must qualify as a value anchor");

    match top_level_scan_op(&plan(db, src).0) {
        PhysicalOp::Unsupported { child, .. } => {
            let generator = child
                .as_deref()
                .expect("the marker must carry the generator");
            match generator {
                PhysicalOp::ApplyUnwind { child, .. } => {
                    assert!(
                        child.is_none(),
                        "a leading generator must have no driving child, even under a marker"
                    );
                }
                other => panic!("expected the marker's own child to be ApplyUnwind, got {other:?}"),
            }
        }
        other => panic!("expected Unsupported, got {other:?}"),
    }

    let p = params(&[("rows", Value::List(vec![Value::Int(1)]))]);
    let err = run_with_params(db, src, &p).unwrap_err();
    assert!(matches!(err, ExecError::Unsupported(_)));

    owned.close().unwrap();
}

#[test]
fn post_with_unwind_combined_with_a_value_anchored_marker_has_the_ordinary_unit_driving_child() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("post-with-marker-shape").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Same value-anchor shape as the leading case, but the generator itself is now post-`WITH` --
    // its own `child` must be the ordinary `Unit` idiom, still never repurposed by the marker
    // wrapping it (Codex round-1 review finding 1).
    let src = "MATCH (x:Person) WITH x UNWIND $rows AS r MATCH (a:Person) WHERE a.key = r \
               RETURN x, a, r";
    bind_only(db, src).expect("a post-WITH UNWIND row must qualify as a value anchor");

    match top_level_scan_op(&plan(db, src).0) {
        PhysicalOp::Unsupported { child, .. } => {
            let generator = child
                .as_deref()
                .expect("the marker must carry the generator");
            match generator {
                PhysicalOp::ApplyUnwind { child, .. } => {
                    assert!(
                        matches!(child.as_deref(), Some(PhysicalOp::Unit { .. })),
                        "a post-WITH generator's own child must be the ordinary Unit idiom, got \
                         {child:?}"
                    );
                }
                other => panic!("expected the marker's own child to be ApplyUnwind, got {other:?}"),
            }
        }
        other => panic!("expected Unsupported, got {other:?}"),
    }

    let p = params(&[("rows", Value::List(vec![Value::Int(1)]))]);
    let err = run_with_params(db, src, &p).unwrap_err();
    assert!(matches!(err, ExecError::Unsupported(_)));

    owned.close().unwrap();
}

/// Was `post_with_unwind_combined_with_a_provably_empty_pattern_still_refuses_via_unsupported`
/// until sub-slice 4b Pass 6 activated the compiler arm (see the file header). This is also the
/// regression test for that pass's `EmptyScan` correction: the arm must short-circuit the segment,
/// not delegate to the generator and lose the provably-empty pattern.
#[test]
fn post_with_unwind_combined_with_a_provably_empty_pattern_yields_zero_rows() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("empty-scan-unwind").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    // Two real nodes, so the leading `MATCH (a)` genuinely carries rows into the second segment.
    // Without them this test is vacuous: an empty incoming stream starves the generator's own
    // driving `Unit`, so the segment yields zero rows however the `EmptyScan` arm behaves, and the
    // assertion below would pass even against an arm that dropped the provably-empty pattern
    // entirely. With them, that bug produces |carried| x |items| rows instead of none.
    {
        let w = db.begin_write().unwrap();
        w.create_node(Vec::new(), PropMap::new()).unwrap();
        w.create_node(Vec::new(), PropMap::new()).unwrap();
        w.commit().unwrap();
    }

    // Originally a 4a-era guard (Codex round-3 finding 1) that an unrelated, provably-unmatchable
    // pattern (an un-interned label -- `NeverInterned` is deliberately never `intern_label`'d)
    // coexisting with this segment's own opening UNWIND must not let the statement silently
    // succeed. `a`'s own re-match connects this segment's pattern via `a`'s carried vertex identity
    // (ordinary, unmarked `PatternScan`, `has_unknown_name()` true), so `driving` attaches to
    // `PhysicalOp::EmptyScan`.
    //
    // Pass 6 inverted which outcome is the wrong one. `EmptyScan` no longer refuses: it compiles
    // its generator child and wraps it in a zero-bound `Limit`, short-circuiting the segment. Zero
    // rows is now the *correct* answer, and the defect to guard against is emitting one row per
    // generated item -- which is what compiling the generator alone, dropping the provably-empty
    // pattern, would produce (see the assertion below).
    let src = "MATCH (a) WITH a UNWIND $rows AS r MATCH (a:NeverInterned) RETURN a, r";
    bind_only(db, src).expect("must still bind: a's own re-match is an ordinary carried pattern");

    match top_level_scan_op(&plan(db, src).0) {
        PhysicalOp::EmptyScan { child, .. } => {
            assert!(
                matches!(child.as_deref(), Some(PhysicalOp::ApplyUnwind { .. })),
                "the generator must still be attached to the provably-empty marker, got {child:?}"
            );
        }
        other => panic!("expected EmptyScan, got {other:?}"),
    }

    // Sub-slice 4b Pass 6: the generator executes now, so "must not silently succeed with an empty
    // result" is no longer served by refusing -- it is served by the segment genuinely producing
    // zero rows, because `a:NeverInterned` still cannot match. The hazard the 4a-era assertion was
    // guarding against has inverted: the wrong outcome today would be *one row per generated item*,
    // which is what compiling the generator alone and dropping the provably-empty pattern would
    // produce.
    let p = params(&[(
        "rows",
        Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
    )]);
    let rs = run_with_params(db, src, &p).expect("must execute");
    assert_eq!(
        rs.rows.len(),
        0,
        "a coexisting provably-unmatchable pattern must yield zero rows -- never one per \
         generated item"
    );

    let outcome = run_profile_with_params(db, src, &p);
    match outcome {
        ProfileOutcome::Complete { result, .. } => assert_eq!(result.rows.len(), 0),
        other => panic!("expected Complete with zero rows, got {other:?}"),
    }

    owned.close().unwrap();
}
