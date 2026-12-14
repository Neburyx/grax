//! Core-P6B Slice 4, sub-slice 4b, Pass 8 (Story 20, proof-only): the exact resource-boundary
//! matrix, reached through **real statements** rather than by constructing operators directly under
//! `cap.a4.unwind.limits` and `cap.a4.plan_shape.unwind_generator`.
//!
//! What this file checks: a statement exactly at a cap succeeds; one list element or row past it,
//! or a governor refusal, fails before the clone it would need or before any mutation; the eager
//! and delete frontiers share one finite row cap.
//!
//! Five admission paths — the complete *inventory* of enforcement points. Only **three** of them
//! fire on an `UNWIND` plan; the eager and delete caps are **shadowed** there (the generator shares
//! their `max_rows` and refuses first — see `the_write_path_row_bound_...`'s doc for the profile
//! evidence), so those two are reached instead through real **non-`UNWIND`** write statements,
//! where the frontier is the first enforcement point.
//!
//! | Path | Enforcement point | Reached here by |
//! |---|---|---|
//! | list | `unwind.rs`'s `Cap("max_unwind_list_len")`, before any reservation or clone | an `UNWIND` read, both halves |
//! | row | `unwind.rs`'s cumulative `emitted_rows` vs `max_rows` | an `UNWIND` read, both halves |
//! | byte | `unwind.rs`'s `MemoryOwner::Unwind` governor charge, before the single clone | an `UNWIND` read, both *outcomes* (not an exact fit — see below) |
//! | eager | `eager.rs`'s `Cap("max_rows")`, before any mutation | a non-`UNWIND` `MATCH … SET`, both halves |
//! | delete | `delete.rs`'s `Cap("max_rows")`, before any deletion | a non-`UNWIND` `MATCH … DELETE`, both halves |
//!
//! The byte path is the one exception to "both halves here": end to end the governor is shared with
//! every other operator, so an exact-fit assertion would be meaningless. Its exact-fit boundary is
//! owned by `byte_reservation_that_exactly_fits_succeeds` in `grax-traverse`'s `unwind.rs`, where
//! the generator is the governor's sole consumer.
//!
//! `materialize.rs`'s own `max_rows` (`:150`, `:260`) is **not** a sixth path: it sits above the
//! generator and nothing between them can multiply rows — a standalone pattern alongside the
//! generator never binds (`PatternNotConnected`) and a second `UNWIND` per segment does not parse.
//! `exec.rs`'s cap is write-profile-only, and `applyseek.rs`'s is unreachable because `ApplySeek`
//! and `UNWIND` are mutually exclusive (sub-slice 4a).
//!
//! The unit-level counterparts live with their operators (`grax-traverse`'s `unwind.rs`,
//! `control_tests.rs`); this file owns the integration matrix.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, PropMap, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write_and_commit, lower_physical, lower_statement,
    parse_statement, push_down_filters, select_seed_and_order, BoundParsedStatement,
    BoundStatement, ExecError, PhysicalParsedStatement, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};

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

fn plan_read(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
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

/// A read through a real statement, under `caps` and a governor of `gov_bytes`.
fn read_with(
    db: &Database,
    src: &str,
    p: &HashMap<String, Value>,
    caps: Caps,
    gov_bytes: usize,
) -> Result<ResultSet, ExecError> {
    let (physical, scopes) = plan_read(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(gov_bytes);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        p,
        db.database_id(),
        &gov,
        caps,
    )
}

/// A commit-owning write through a real statement, under `caps`.
fn write_with(
    db: &Database,
    src: &str,
    p: &HashMap<String, Value>,
    caps: Caps,
) -> Result<ResultSet, ExecError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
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
        p,
        db.database_id(),
        &gov,
        caps,
        None,
        None,
    )
}

fn caps_with(max_rows: u64, max_unwind_list_len: u64) -> Caps {
    Caps {
        max_rows,
        max_unwind_list_len,
        ..Caps::default()
    }
}

fn rows(n: i64) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert(
        "rows".to_string(),
        Value::List((1..=n).map(Value::Int).collect()),
    );
    p
}

fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("T").unwrap();
    // The delete-carrying fixture creates a surviving `:Keep` marker per row so its execution is
    // observable rather than inferred from a net-zero count.
    w.intern_label("Keep").unwrap();
    w.intern_propkey("v").unwrap();
    w.commit().unwrap();
}

/// Nodes labelled `:T`, so the delete-frontier fixture has real entities to delete.
fn seed_t(db: &Database, n: usize) {
    let w = db.begin_write().unwrap();
    let t = w.intern_label("T").unwrap();
    for _ in 0..n {
        w.create_node(vec![t], PropMap::new()).unwrap();
    }
    w.commit().unwrap();
}

/// `(node name, rows)` in plan pre-order from a profiled commit-owning write — used to prove which
/// operator actually refused.
fn profile_write(
    db: &Database,
    src: &str,
    p: &HashMap<String, Value>,
    caps: Caps,
) -> Vec<(String, u64)> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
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
    let plan = match grax_query::execute_profile_and_commit(
        &physical,
        &scopes,
        w,
        p,
        db.database_id(),
        &gov,
        caps,
    ) {
        grax_query::ProfileOutcome::Partial { plan, .. } => plan,
        other => panic!("expected a Partial profile from a capped drive, got {other:?}"),
    };
    fn walk(n: &grax_query::ProfiledNode, out: &mut Vec<(String, u64)>) {
        out.push((n.name.clone(), n.rows));
        for c in &n.children {
            walk(c, out);
        }
    }
    let mut out = Vec::new();
    for n in &plan.segments {
        walk(n, &mut out);
    }
    out
}

/// Every persisted `:T.v`, sorted, absent rendered as `None` — the observable that makes `SET`
/// discriminating (round-2 review finding: a node count is unchanged whether every `SET` ran, none
/// ran, or a prefix ran).
fn t_values(db: &Database) -> Vec<Option<i64>> {
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let (physical, scopes) = plan_read(db, "MATCH (t:T) RETURN t.v");
    let gov = MemoryGovernor::new(1 << 20);
    let rs = execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .expect("read-back must succeed");
    let mut out: Vec<Option<i64>> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax_core::ResultCell::Value(Value::Int(n)) => Some(*n),
            grax_core::ResultCell::Value(Value::Null) => None,
            other => panic!("expected Int or Null, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn keep_count(db: &Database) -> usize {
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let (physical, scopes) = plan_read(db, "MATCH (k:Keep) RETURN k");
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
    .expect("read-back must succeed")
    .rows
    .len()
}

fn is_cap(err: &ExecError, which: &str) -> bool {
    matches!(err, ExecError::Traverse(TraverseError::Cap(c)) if *c == which)
}

// ================================================================================================
// list admission
// ================================================================================================

#[test]
fn list_cap_exact_succeeds_and_one_past_refuses_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("list-cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // Exact: three items against a cap of three.
    let rs = read_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &rows(3),
        caps_with(u64::MAX, 3),
        1 << 20,
    )
    .expect("exactly at the list cap must succeed");
    assert_eq!(rs.rows.len(), 3);

    // One past: the same statement with a cap of two.
    let err = read_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &rows(3),
        caps_with(u64::MAX, 2),
        1 << 20,
    )
    .expect_err("one past the list cap must refuse");
    assert!(
        is_cap(&err, "max_unwind_list_len"),
        "expected Cap(\"max_unwind_list_len\"), got {err:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// row admission (the generator's own cumulative counter)
// ================================================================================================

#[test]
fn row_cap_exact_succeeds_and_one_past_refuses_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("row-cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let rs = read_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &rows(4),
        caps_with(4, u64::MAX),
        1 << 20,
    )
    .expect("exactly at the row cap must succeed");
    assert_eq!(rs.rows.len(), 4);

    let err = read_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &rows(5),
        caps_with(4, u64::MAX),
        1 << 20,
    )
    .expect_err("one past the row cap must refuse");
    assert!(
        is_cap(&err, "max_rows"),
        "expected Cap(\"max_rows\"), got {err:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// byte admission (the governor)
// ================================================================================================

#[test]
fn byte_admission_admits_under_an_ample_governor_and_refuses_cleanly_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("byte-cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let p = rows(3);

    // Round-1 review correction: this test is deliberately NOT an exact-fit proof, and no longer
    // claims to be. End to end the governor is shared with every other operator in the statement,
    // so a knife-edge byte count would be meaningless and brittle. What it proves is the two
    // *outcomes* through a real statement: an ample governor admits the generator, and a governor
    // too small for its charge refuses with a `Resource` error rather than a `Cap`.
    //
    // The genuine **exact-fit** boundary is owned by `byte_reservation_that_exactly_fits_succeeds`
    // in `grax-traverse`'s own `unwind.rs`, where the generator's charge is the governor's only
    // consumer and equality is therefore observable at all.
    let rs = read_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &p,
        caps_with(u64::MAX, u64::MAX),
        1 << 20,
    )
    .expect("an ample governor admits the generator");
    assert_eq!(rs.rows.len(), 3);

    let err = read_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &p,
        caps_with(u64::MAX, u64::MAX),
        1,
    )
    .expect_err("a 1-byte governor cannot admit the generator's own charge");
    assert!(
        matches!(err, ExecError::Traverse(TraverseError::Resource(_))),
        "a governor refusal must be a Resource error, not a Cap: got {err:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// the write path's row bound, and why the frontier caps are shadowed here
// ================================================================================================

/// **Attribution finding, verified rather than assumed.** The generator and both write frontiers
/// read the *same* `Caps::max_rows`, and nothing between them multiplies rows — so the generator's
/// own cumulative check always fires at or before a frontier's. Profiling a 4-row statement under
/// `max_rows: 3` shows `[("Create", 0), ("ApplyUnwind", 3)]`: the generator emitted exactly three
/// and refused the fourth, and the write clause saw **zero** rows. The eager frontier never
/// examined a fourth row at all.
///
/// So on an `UNWIND` plan the eager and delete frontier caps are **shadowed**, and this test does
/// not claim otherwise. What it proves is the acceptance bullet's write-path half: exactly-at-cap
/// commits in full, and one-past refuses **before any mutation is committed**. The frontier caps'
/// own boundaries are owned by `grax-traverse`'s unit tests
/// (`eager_enforces_max_rows_exact_boundary_succeeds` / `..._one_past_the_cap_before_reserve_or_clone`,
/// `delete_enforces_max_rows_*`), which drive those operators directly and so can reach a boundary
/// no `UNWIND` statement can.
///
/// An earlier draft of this test was named for the eager frontier and would have credited it with a
/// refusal it never performed — the same unearned-attribution mistake this sub-slice's reviews
/// caught three times in Pass 7.
#[test]
fn the_write_path_row_bound_exact_succeeds_and_one_past_refuses_before_mutation() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("eager-cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    schema(db);

    let count = |db: &Database| db.node_count().unwrap();

    // Exact: three generated rows against a cap of three commits all three.
    let before = count(db);
    write_with(
        db,
        "UNWIND $rows AS r CREATE (:T {v: r})",
        &rows(3),
        caps_with(3, u64::MAX),
    )
    .expect("exactly at the cap must succeed");
    assert_eq!(count(db), before + 3);

    // One past: four generated rows against the same cap of three must refuse *and mutate nothing*.
    let before = count(db);
    let err = write_with(
        db,
        "UNWIND $rows AS r CREATE (:T {v: r})",
        &rows(4),
        caps_with(3, u64::MAX),
    )
    .expect_err("one past the cap must refuse");
    assert!(
        is_cap(&err, "max_rows"),
        "expected Cap(\"max_rows\"), got {err:?}"
    );
    assert_eq!(
        count(db),
        before,
        "the refusal must land before any mutation is committed"
    );

    // Pin the shadowing itself, rather than only describing it in the doc comment above: the
    // generator emitted exactly `max_rows` rows and the write clause saw none of them. If a future
    // change let a frontier fire first, this vector changes and the test fails -- which is what
    // makes the attribution claim load-bearing instead of decorative.
    assert_eq!(
        profile_write(
            db,
            "UNWIND $rows AS r CREATE (:T {v: r})",
            &rows(4),
            caps_with(3, u64::MAX),
        ),
        vec![("Create".to_string(), 0), ("ApplyUnwind".to_string(), 3)],
        "the generator's own cumulative cap fires first; the frontier never sees the extra row"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// delete frontier
// ================================================================================================

/// The delete-carrying write path's counterpart. Same shadowing caveat: **the refusal here is the
/// generator's**, not the delete frontier's — `delete.rs`'s own boundary is reached by
/// `delete_frontier_cap_is_reachable_and_exact_through_a_non_unwind_write` below and by its unit
/// tests.
///
/// Round-2 review finding: an earlier version was marker-free and therefore vacuous on its exact
/// branch — a net-zero node count is satisfied just as well by the create/delete pair never
/// executing. Each row now also creates a surviving `:Keep` marker, so `Keep == 3` witnesses that
/// the statement ran while `T == 0` witnesses that the deletions happened.
#[test]
fn the_delete_carrying_write_path_exact_succeeds_and_one_past_deletes_nothing() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("delete-cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    schema(db);

    // Exact: three generated rows, each creating its own `:T` node plus a surviving `:Keep` marker,
    // then deleting the `:T`. The marker count is the witness that the statement ran -- a net-zero
    // `:T` count alone would be satisfied just as well by the pair never executing.
    let src = "UNWIND $rows AS r CREATE (n:T {v: r}) CREATE (:Keep {v: r}) DELETE n";
    write_with(db, src, &rows(3), caps_with(3, u64::MAX)).expect("exactly at the cap must succeed");
    assert_eq!(
        keep_count(db),
        3,
        "the surviving markers witness that the statement actually ran"
    );
    assert_eq!(
        t_values(db),
        Vec::<Option<i64>>::new(),
        "and every created :T node was deleted"
    );

    // One past: four rows against the same cap of three must refuse and commit nothing. The
    // refusal is the **generator's** cumulative cap, not the delete frontier's (see this test's
    // doc comment) -- round-2 review finding corrected that attribution here.
    let err = write_with(db, src, &rows(4), caps_with(3, u64::MAX))
        .expect_err("one past the cap must refuse");
    assert!(
        is_cap(&err, "max_rows"),
        "expected Cap(\"max_rows\"), got {err:?}"
    );
    assert_eq!(
        keep_count(db),
        3,
        "only the successful drive's markers survive -- the refused drive committed none"
    );
    assert_eq!(
        t_values(db),
        Vec::<Option<i64>>::new(),
        "and the refused drive created no :T node either"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// The eager and delete frontier caps, reached through real *non-`UNWIND`* write statements.
// ================================================================================================

// Round-1 review finding: crediting these two frontier halves solely to `grax-traverse`'s operator
// unit tests under-delivers "exact resource-boundary **integration**". The frontiers are shadowed
// only when the generator shares their `max_rows` -- an ordinary `MATCH`-driven write has no
// generator, so its frontier is the *first* enforcement point and is reachable through a real
// statement with an explicit test cap. These two tests close that gap; `UNWIND`'s own shadowing is
// unchanged and still pinned above.

/// `Eager`'s own `max_rows` boundary through a real statement: exactly-at-cap commits in full, and
/// one-past refuses **before any mutation**.
#[test]
fn eager_frontier_cap_is_reachable_and_exact_through_a_non_unwind_write() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("eager-frontier").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    schema(db);
    let count = |db: &Database| db.node_count().unwrap();

    // Three `:T` nodes to drive the write frontier.
    seed_t(db, 3);
    let seeded = count(db);

    // Exact: three driving rows against a cap of three commits all three updates.
    write_with(
        db,
        "MATCH (t:T) SET t.v = 1",
        &HashMap::new(),
        caps_with(3, u64::MAX),
    )
    .expect("exactly at the eager frontier cap must succeed");
    assert_eq!(count(db), seeded, "SET creates nothing");
    // Property state, not the count: round-2 review finding -- the count is identical whether every
    // SET ran, none ran, or a prefix ran before refusing.
    assert_eq!(
        t_values(db),
        vec![Some(1), Some(1), Some(1)],
        "every one of the three nodes was actually updated"
    );

    // One past: a fourth `:T` makes four driving rows against the same cap of three. The eager
    // frontier is the first enforcement point here -- there is no generator to shadow it.
    seed_t(db, 1);
    let before = count(db);
    let err = write_with(
        db,
        "MATCH (t:T) SET t.v = 2",
        &HashMap::new(),
        caps_with(3, u64::MAX),
    )
    .expect_err("one past the eager frontier cap must refuse");
    assert!(
        is_cap(&err, "max_rows"),
        "expected Cap(\"max_rows\"), got {err:?}"
    );
    assert_eq!(
        count(db),
        before,
        "the eager frontier must refuse before any mutation is committed"
    );
    // The discriminating half: the three original values are untouched (still 1, not 2) and the
    // fourth node's `v` is still absent -- so not even a partial prefix of the refused SET landed.
    assert_eq!(
        t_values(db),
        vec![None, Some(1), Some(1), Some(1)],
        "no SET from the refused drive was committed, not even a prefix"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// `Delete`'s own `max_rows` boundary through a real statement, same structure — and here the
/// node count is directly discriminating, since a successful drive deletes.
#[test]
fn delete_frontier_cap_is_reachable_and_exact_through_a_non_unwind_write() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("delete-frontier").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    schema(db);
    let count = |db: &Database| db.node_count().unwrap();

    // One past first, so the failure is observed against a known non-empty graph: four nodes
    // against a cap of three must refuse and delete nothing.
    seed_t(db, 4);
    let before = count(db);
    assert_eq!(before, 4);
    let err = write_with(
        db,
        "MATCH (t:T) DELETE t",
        &HashMap::new(),
        caps_with(3, u64::MAX),
    )
    .expect_err("one past the delete frontier cap must refuse");
    assert!(
        is_cap(&err, "max_rows"),
        "expected Cap(\"max_rows\"), got {err:?}"
    );
    assert_eq!(
        count(db),
        before,
        "the delete frontier must refuse before any deletion is committed"
    );

    // Exact: raise the cap to four and the same statement now deletes all four.
    write_with(
        db,
        "MATCH (t:T) DELETE t",
        &HashMap::new(),
        caps_with(4, u64::MAX),
    )
    .expect("exactly at the delete frontier cap must succeed");
    assert_eq!(count(db), 0, "all four nodes deleted");

    drop(borrowed);
    owned.close().unwrap();
}
