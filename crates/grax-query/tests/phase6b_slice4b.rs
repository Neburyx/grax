//! Core-P6B Slice 4, sub-slice 4b, Pass 2 (Stories 4-6): plan-shape-conditional default `Caps`
//! (ADR-084, R13). `Caps::default()` stays `u64::MAX`/`u64::MAX` for `max_rows`/
//! `max_unwind_list_len`, unaffected here — this file proves `default_caps_for` (the one exhaustive
//! detection point Story 4 provides) returns that same default for every plan without an
//! `ApplyUnwind` node anywhere in it, and the finite `1_000_000`/`1_000_000` defaults for every plan
//! that has one, however deeply nested or across whichever `PhysicalPlan`/`PhysicalOp` wrapping.
//! This file covers only which `Caps` a plan is *paired with*, never whether it executes: Pass 2
//! landed the pairing while `ApplyUnwind`'s compiler arm still refused unconditionally. Pass 6
//! activated that arm, so those same finite caps are now load-bearing -- see
//! `phase6b_slice4b_live.rs` for the execution and attribution proofs.

use std::collections::{BTreeMap, BTreeSet};

use grax_index::PropIndex;
use grax_query::{
    bind_statement, default_caps_for, lower_physical, lower_statement, push_down_filters,
    select_seed_and_order, BoundParsedStatement, BoundStatement, PhysicalParsedStatement, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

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

/// Mirrors `phase6b_slice4a.rs`'s own `plan` helper exactly (no shared test-support module exists
/// between this crate's phase test files).
fn plan(db: &Database, src: &str) -> PhysicalParsedStatement {
    let parsed = grax_query::parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (_scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &_scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    lower_physical(seeded, &index)
}

#[test]
fn default_caps_for_a_plain_plan_matches_caps_default() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("plain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let physical = plan(owned.handle(), "MATCH (a) RETURN a");
    let caps = default_caps_for(&physical);
    let expected = grax_traverse::Caps::default();
    assert_eq!(caps.max_rows, expected.max_rows);
    assert_eq!(caps.max_unwind_list_len, expected.max_unwind_list_len);
    owned.close().unwrap();
}

#[test]
fn default_caps_for_a_leading_unwind_plan_returns_the_finite_defaults() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("leading").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let physical = plan(owned.handle(), "UNWIND $rows AS r RETURN r");
    let caps = default_caps_for(&physical);
    assert_eq!(caps.max_rows, 1_000_000);
    assert_eq!(caps.max_unwind_list_len, 1_000_000);
    owned.close().unwrap();
}

#[test]
fn default_caps_for_a_post_with_unwind_nested_under_expand_returns_the_finite_defaults() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("nested-expand").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_reltype("R").unwrap();
        w.commit().unwrap();
    }
    // The generator nests *inside* the pattern's own Expand (per sub-slice 4a's own established
    // nesting-direction proof) -- this proves the detection walk still finds it there, not only at
    // the outermost position.
    let physical = plan(
        db,
        "MATCH (a) WITH a UNWIND $rows AS r MATCH (a)-[:R]->(b) RETURN a, b, r",
    );
    let caps = default_caps_for(&physical);
    assert_eq!(caps.max_rows, 1_000_000);
    assert_eq!(caps.max_unwind_list_len, 1_000_000);
    owned.close().unwrap();
}

#[test]
fn default_caps_for_a_create_index_statement_is_caps_default() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ddl").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("name").unwrap();
        w.commit().unwrap();
    }
    {
        let parsed =
            grax_query::parse_statement("CREATE INDEX ON :Person(name)").expect("must parse");
        let catalog = db.catalog().unwrap();
        let bound = bind_statement(&parsed, &catalog).expect("must bind");
        let logical = lower_statement(&bound);
        let (scopes, carried) = scopes_and_carried(&bound);
        let pushed = push_down_filters(logical, &scopes);
        let view = db.snapshot_read().unwrap();
        let stats = StoreGraphStats::new(&view);
        let index = PropIndex::new(&view);
        let seeded =
            select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
        let physical = lower_physical(seeded, &index);
        let caps = default_caps_for(&physical);
        let expected = grax_traverse::Caps::default();
        assert_eq!(caps.max_rows, expected.max_rows);
        assert_eq!(caps.max_unwind_list_len, expected.max_unwind_list_len);
    }
    owned.close().unwrap();
}

#[test]
fn default_caps_for_a_write_plan_with_apply_unwind_still_detects_it() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("write").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("x").unwrap();
        w.commit().unwrap();
    }
    // Proves the walk descends through `PhysicalPlan::Create`'s own `input`, not only through bare
    // `PhysicalPlan::Scan`.
    let physical = plan(db, "UNWIND $rows AS r CREATE (n:Person {x: r})");
    let caps = default_caps_for(&physical);
    assert_eq!(caps.max_rows, 1_000_000);
    assert_eq!(caps.max_unwind_list_len, 1_000_000);
    owned.close().unwrap();
}
