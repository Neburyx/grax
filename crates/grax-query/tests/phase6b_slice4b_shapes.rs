//! Core-P6B Slice 4, sub-slice 4b, Pass 7 (Story 17, proof-only): the `UNWIND` source-shape and
//! scope matrix, proven **through live execution** rather than at the unit or bind layer under
//! `cap.a4.unwind.subset` and `cap.a4.plan_shape.unwind_generator`.
//!
//! Pass 6's `phase6b_slice4b_live.rs` already proved **seven** of this story's eleven named facets
//! end to end (null, empty list, ordered heterogeneous list, scalar, bytes, map, and the nested
//! per-row field — bytes and map as scalar variants, with structural value preservation asserted).
//! This file closes the remaining **four**, each of which was previously proven only *below* live
//! execution:
//!
//! | Facet | Was proven at | Closed here by |
//! |---|---|---|
//! | missing nested field | `grax-traverse` unit `resolve_property_absent_key_is_null` | `missing_nested_field_yields_zero_rows_end_to_end` |
//! | non-map nested base | `grax-traverse` unit `resolve_property_non_map_base_is_null` | `non_map_nested_base_yields_zero_rows_end_to_end` |
//! | bare-alias preservation | bind level, `phase6b_slice4a.rs` | `bare_alias_preserves_provenance_through_multiple_with_hops_live` |
//! | computed-alias rejection | bind level, same file | `computed_alias_is_rejected_as_a_statement_level_diagnostic` |
//!
//! (A rename chain across multiple `WITH` hops is the *mechanism* the bare-alias test uses, not a
//! separate facet — an earlier draft miscounted it as one.)
//!
//! plus one table-driven test that **consolidates** the whole admitted matrix in a single place.
//! It runs independent statements rather than composing rules within one statement, and so overlaps
//! Pass 6's per-rule tests by design; its value is that a regression fixing one rule by breaking
//! another becomes visible in one table.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{ErrorCode, MemoryGovernor, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    select_seed_and_order, BindError, BoundParsedStatement, BoundStatement, ExecError,
    PhysicalParsedStatement, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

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

fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    (lower_physical(seeded, &index), scopes)
}

fn run(db: &Database, src: &str, p: &HashMap<String, Value>) -> Result<ResultSet, ExecError> {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        p,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn bind_only(db: &Database, src: &str) -> Result<BoundParsedStatement, BindError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    bind_statement(&parsed, &catalog)
}

fn rows(items: Vec<Value>) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(items));
    p
}

fn one(value: Value) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert("rows".to_string(), value);
    p
}

fn map_of(pairs: &[(&str, Value)]) -> Value {
    Value::Map(
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

// ================================================================================================
// The two facets that existed only as `grax-traverse` unit tests on `UnwindSource::resolve`.
// ================================================================================================

/// ADR-083: an absent key resolves to `Value::Null`, and null emits zero rows. Proven end to end
/// here — the unit test (`resolve_property_absent_key_is_null`) proves the resolver returns null,
/// but not that a whole statement therefore produces no rows.
#[test]
fn missing_nested_field_yields_zero_rows_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("missing-field").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // Two outer rows, neither carrying `items`; one has a *different* key, so this also covers
    // "the map exists and is non-empty, the key just is not in it".
    let p = rows(vec![
        map_of(&[("other", Value::Int(1))]),
        map_of(&[("another", Value::Str("x".into()))]),
    ]);
    let rs = run(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
        &p,
    )
    .expect("must execute");
    assert_eq!(
        rs.rows.len(),
        0,
        "an absent nested key is null, and null emits zero rows"
    );

    // Positive control, in the same test: the identical statement over outer rows that DO carry
    // `items` returns rows. Without this the zero above is not evidence of the null rule -- it
    // would also hold if the nested generator were broken outright, or if the outer stream were
    // empty. (Pass 6 shipped exactly that vacuity in a first draft; see its Deviation 2.)
    let present = rows(vec![
        map_of(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        map_of(&[("items", Value::List(vec![Value::Int(3)]))]),
    ]);
    let control = run(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
        &present,
    )
    .expect("must execute");
    assert_eq!(
        control.rows.len(),
        3,
        "control: the same statement over present keys does produce rows"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// ADR-083/084: a non-`Map` base resolves to `Value::Null` too, so again zero rows. The resolver
/// deliberately does not replicate `read_property`'s wider hydration; this proves the statement-level
/// consequence for the shapes a live generator can actually produce.
#[test]
fn non_map_nested_base_yields_zero_rows_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("non-map-base").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // The outer generator's items are scalars and a list -- never maps -- so `r.items` has a
    // non-map base on every row.
    for outer in [
        Value::List(vec![Value::Int(1), Value::Int(2)]),
        Value::List(vec![Value::Str("s".into())]),
        Value::List(vec![Value::Bool(true)]),
        Value::List(vec![Value::List(vec![Value::Int(9)])]),
        Value::List(vec![Value::Null]),
    ] {
        let p = one(outer.clone());
        let rs = run(
            db,
            "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
            &p,
        )
        .expect("must execute");
        assert_eq!(
            rs.rows.len(),
            0,
            "a non-map nested base is null, so zero rows, for outer {outer:?}"
        );
    }

    // Positive control: swap only the base's type -- same statement, same shape, maps this time --
    // and rows appear. This is what makes the zeros above attributable to the non-map base rather
    // than to a broken nested generator or an empty outer stream.
    let control = run(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
        &rows(vec![map_of(&[(
            "items",
            Value::List(vec![Value::Int(1), Value::Int(2)]),
        )])]),
    )
    .expect("must execute");
    assert_eq!(
        control.rows.len(),
        2,
        "control: a map base with the key present does produce rows"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// Scope/provenance facets that existed only at bind level.
// ================================================================================================

/// ADR-083's provenance rule survives renaming across multiple `WITH` hops, proven by *executing*
/// a nested `UNWIND` whose base reached it through two renames. Bind-level coverage
/// (`phase6b_slice4a.rs`) proves the slot keeps its UNWIND origin; this proves rows actually flow.
#[test]
fn bare_alias_preserves_provenance_through_multiple_with_hops_live() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("bare-alias").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let p = rows(vec![
        map_of(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        map_of(&[("items", Value::List(vec![Value::Int(3)]))]),
    ]);
    let rs = run(
        db,
        "UNWIND $rows AS r WITH r AS q WITH q AS s UNWIND s.items AS i RETURN i",
        &p,
    )
    .expect("a bare rename chain must keep UNWIND provenance and execute");
    let got: Vec<i64> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax_core::ResultCell::Value(Value::Int(n)) => *n,
            other => panic!("expected Int, got {other:?}"),
        })
        .collect();
    assert_eq!(
        got,
        vec![1, 2, 3],
        "all inner items, in outer-then-inner order, after two renames"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// The reserved exclusion at the **real statement boundary**, not merely at `bind_statement`.
///
/// Round-1 review finding: an earlier draft called a second direct `bind_statement` assertion
/// "statement-level", which it is not — that is the same layer `phase6b_slice4a.rs` already covers.
/// This drives the complete source through `grax_query::execute_statement`, the parse → dispatch →
/// execute entry point, and asserts the classification a caller actually receives. The bind-level
/// assertion is retained alongside it, because `StatementFailure` carries only an `ErrorCode` — so
/// the boundary proves *what the user sees* and the bind call proves *which variant produced it*.
#[test]
fn computed_alias_is_rejected_as_a_statement_level_diagnostic() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("computed-alias").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let src = "UNWIND $rows AS r WITH r + 1 AS q UNWIND q.x AS z RETURN z";

    // (a) at the real statement boundary: the caller-visible classification.
    let gov = MemoryGovernor::new(1 << 20);
    let failure = grax_query::execute_statement(
        db,
        src,
        &rows(vec![Value::Int(1)]),
        &gov,
        Caps::default(),
        grax_query::QueryLogCtx::with_request_id(None),
    )
    .expect_err("a computed alias must not be admitted as a nested UNWIND source");
    assert_eq!(
        failure.code,
        ErrorCode::UnsupportedStatement,
        "the exclusion must surface to a caller as an unsupported-statement diagnostic"
    );

    // (b) and the precise variant behind it, which the boundary's `ErrorCode` erases.
    let err = bind_only(db, src).expect_err("must not bind");
    assert!(
        matches!(err, BindError::UnsupportedUnwindSource { .. }),
        "expected UnsupportedUnwindSource, got {err:?}"
    );
    assert_eq!(err.code(), ErrorCode::UnsupportedStatement);

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// The whole admitted matrix as one consolidated acceptance table. Overlaps Pass 6's isolated
// per-rule tests by design; see the test's own doc for what it does and does not prove.
// ================================================================================================

/// One **consolidated acceptance table** for ADR-083's row-generation contract, so the matrix is
/// legible as a matrix in a single place.
///
/// Each row is an independent statement, so this neither composes rules within one statement nor
/// catches anything an isolated per-rule test would miss — Pass 6 already proves each rule
/// individually, with value-level assertions. Its value is presentational: the complete admitted
/// matrix and its exact expected row counts are readable together, against the acceptance bullet.
/// (Round-1 and round-2 review findings: earlier drafts claimed it proved the rules hold "together"
/// and would catch a regression "even if each isolated test still passed" — both false.)
#[test]
fn every_admitted_source_shape_executes_with_its_exact_row_count() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("matrix").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let cases: Vec<(&str, Value, usize)> = vec![
        ("null", Value::Null, 0),
        ("empty list", Value::List(Vec::new()), 0),
        (
            "three-item list",
            Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
            3,
        ),
        (
            "heterogeneous list",
            Value::List(vec![Value::Int(1), Value::Str("a".into()), Value::Null]),
            3,
        ),
        ("scalar int", Value::Int(7), 1),
        ("scalar float", Value::Float(1.5), 1),
        ("scalar str", Value::Str("s".into()), 1),
        ("scalar bool", Value::Bool(false), 1),
        ("scalar bytes", Value::Bytes(vec![1, 2, 3]), 1),
        ("scalar map", map_of(&[("k", Value::Int(1))]), 1),
        (
            "nested list inside a list is one item, not flattened",
            Value::List(vec![Value::List(vec![Value::Int(1), Value::Int(2)])]),
            1,
        ),
    ];

    for (label, source, expected) in cases {
        let rs = run(db, "UNWIND $rows AS r RETURN r", &one(source.clone()))
            .unwrap_or_else(|e| panic!("{label}: must execute, got {e:?}"));
        assert_eq!(
            rs.rows.len(),
            expected,
            "{label}: ADR-083's row count for {source:?}"
        );
    }

    // The nested-field arm of the same matrix: total rows is the sum of the inner list lengths,
    // which is what "evaluated once per incoming row" means for row counts.
    let p = rows(vec![
        map_of(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        map_of(&[("items", Value::List(Vec::new()))]),
        map_of(&[("items", Value::Int(9))]),
        map_of(&[("items", Value::Null)]),
    ]);
    let rs = run(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
        &p,
    )
    .expect("must execute");
    assert_eq!(
        rs.rows.len(),
        3,
        "2 from the list + 0 from the empty list + 1 from the scalar wrap + 0 from null"
    );

    drop(borrowed);
    owned.close().unwrap();
}
