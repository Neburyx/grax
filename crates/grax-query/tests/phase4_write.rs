//! Phase 4 slice 15a gate: write-execution plumbing + the `Eager` frontier breaker + `CREATE`.
//! Runs end-to-end against a real on-disk `Database`, like
//! `phase4_exec.rs`/`phase4_agg.rs`, but through [`execute_write`] and an explicit [`WriteTxn`]
//! rather than a read-only snapshot.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{LabelId, MemoryGovernor, PropKeyId, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write, execute_write_and_commit, lower_physical,
    lower_statement, parse_statement, push_down_filters, select_seed_and_order, BoundStatement,
    ExecError, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};

struct Schema {
    person: LabelId,
    name: PropKeyId,
}

fn schema(db: &Database) -> Schema {
    let w = db.begin_write().unwrap();
    // KNOWS is interned by the CREATE statements themselves (execution-time interning, ADR) — the
    // schema only needs to pre-seed what a MATCH-only test relies on already existing.
    let s = Schema {
        person: w.intern_label("Person").unwrap(),
        name: w.intern_propkey("name").unwrap(),
    };
    w.commit().unwrap();
    s
}

fn props(pairs: &[(PropKeyId, Value)]) -> PropMap {
    pairs.iter().cloned().collect()
}

/// Plans `src` and executes it as a **write** statement against a fresh [`WriteTxn`], committing
/// only on `Ok` — mirroring the "commit only on full success" contract [`execute_write`]'s own doc
/// describes. Returns the `ResultSet` (read-your-own-writes: `RETURN` sees the statement's own
/// writes) alongside the still-open `Database` so callers can inspect durable state afterward.
fn run_write_res(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let parsed = parse_statement(src).expect("parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
    let physical = lower_physical(seeded, &index);

    let topo = StoreProductTopology::new(w.local_read());
    let write_catalog = w.catalog();
    let gov = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let result = execute_write(
        &physical,
        &scopes,
        &topo,
        &write_catalog,
        &w,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    );
    match result {
        Ok(rs) => {
            w.commit().unwrap();
            Ok(rs)
        }
        Err(e) => {
            w.rollback();
            Err(e)
        }
    }
}

fn run_write(db: &Database, src: &str) -> ResultSet {
    run_write_res(db, src).expect("write execution ok")
}

/// Like [`run_write_res`], but through [`execute_write_and_commit`] — which owns the whole
/// commit/rollback lifecycle itself (rather than this test file's own `w.commit()`/`w.rollback()`
/// match) — so a test can rely on it to correctly roll back a partial write on *any* error,
/// including a non-poisoning one (the M1 review finding: `WriteTxn::commit` only self-protects
/// against a *poisoned* txn; an executor-level failure like `NotAPropertyValue` never poisons it).
fn run_write_and_commit_res(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let parsed = parse_statement(src).expect("parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
    let physical = lower_physical(seeded, &index);

    let gov = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
}

fn run(db: &Database, src: &str) -> ResultSet {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);

    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog2 = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog2,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .expect("execution ok")
}

fn str_at(rs: &ResultSet, r: usize, c: usize) -> String {
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Str(s)) => s.clone(),
        other => panic!("row {r} col {c}: expected Str, got {other:?}"),
    }
}

fn strings(rs: &ResultSet, c: usize) -> Vec<String> {
    let mut out: Vec<String> = (0..rs.rows.len()).map(|r| str_at(rs, r, c)).collect();
    out.sort();
    out
}

#[test]
fn bare_create_makes_one_node() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("bare-create").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    run_write(db, "CREATE (:Person {name: 'Ada'})");

    let rs = run(db, "MATCH (a:Person) RETURN a.name");
    assert_eq!(strings(&rs, 0), vec!["Ada".to_string()]);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_returns_the_created_node_read_your_own_write() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-return").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    // The statement's own RETURN observes the node it just created, in the SAME write statement —
    // ADR-065 read-your-own-writes within one statement (the terminal MaterializeResults reads
    // through the same WriteTxn view the Create operator just wrote into).
    let rs = run_write(db, "CREATE (a:Person {name: 'Bo'}) RETURN a.name");
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(str_at(&rs, 0, 0), "Bo");
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_a_relationship_between_two_fresh_nodes() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-rel").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    run_write(
        db,
        "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
    );
    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS]->(b) RETURN b.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string()]);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_off_a_matched_pattern_reuses_the_matched_node() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-off-match").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    w.commit().unwrap();

    // `a` is MATCH-bound (reused, not created); only `b` and the KNOWS edge are new.
    run_write(
        db,
        "MATCH (a:Person {name: 'A'}) CREATE (a)-[:KNOWS]->(b:Person {name: 'B'})",
    );

    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS]->(b) RETURN b.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string()]);
    // Exactly one :Person named A must still exist -- `a` was reused, not re-created.
    let count = run(db, "MATCH (a:Person {name: 'A'}) RETURN a.name");
    assert_eq!(count.rows.len(), 1);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn write_stmt_eager_halloween() {
    // The Halloween problem: `MATCH (a:Person) CREATE (:Person)` must terminate, creating exactly
    // one new :Person per PRE-EXISTING :Person -- never observing (and multiplying against) its own
    // freshly-created output. Seed 3 pre-existing :Person nodes.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("halloween").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    for i in 0..3 {
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str(format!("P{i}")))]),
        )
        .unwrap();
    }
    w.commit().unwrap();

    run_write(db, "MATCH (a:Person) CREATE (:Person {name: 'new'})");

    // 3 pre-existing + exactly 3 new = 6 total, not an unbounded/looping count.
    let rs = run(db, "MATCH (a:Person) RETURN a.name");
    assert_eq!(rs.rows.len(), 6, "got {:?}", rs.rows);
    let new_count = rs
        .rows
        .iter()
        .filter(|r| matches!(&r[0], ResultCell::Value(Value::Str(n)) if n == "new"))
        .count();
    assert_eq!(new_count, 3, "exactly one new node per pre-existing match");
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_with_an_unseen_label_and_reltype_interns_them() {
    // `:Ghost` and `:HAUNTS` have never been interned before this statement -- CREATE must intern
    // them (at execution time, inside this WriteTxn), not treat them as "matches nothing" the way a
    // MATCH pattern's unknown name would (ADR: write-time names intern only at Coordinator
    // execution, never at bind/plan/EXPLAIN time).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-unseen-names").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    run_write(
        db,
        "CREATE (a:Ghost {label: 'g'})-[:HAUNTS]->(b:Ghost {label: 'h'})",
    );
    let rs = run(db, "MATCH (a:Ghost)-[:HAUNTS]->(b) RETURN a.label, b.label");
    assert_eq!(rs.rows.len(), 1);
    match (&rs.rows[0][0], &rs.rows[0][1]) {
        (ResultCell::Value(Value::Str(a)), ResultCell::Value(Value::Str(b))) => {
            assert_eq!(a, "g");
            assert_eq!(b, "h");
        }
        other => panic!("expected two strings, got {other:?}"),
    }
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_a_chain_of_three_fresh_nodes_in_one_pattern() {
    // a->b->c in a single CREATE path: the second edge's endpoint (b) must see the FIRST edge's
    // freshly-created node, not a stale/unbound slot -- proves the pattern's own written order is
    // respected (start, then each (edge, node) step, left to right).
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-chain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    run_write(
        db,
        "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})-[:KNOWS]->(c:Person {name: 'C'})",
    );
    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN b.name, c.name",
    );
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(str_at(&rs, 0, 0), "B");
    assert_eq!(str_at(&rs, 0, 1), "C");
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_undirected_relationship_is_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-undirected").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    let err = run_write_res(db, "CREATE (a:Person)-[:KNOWS]-(b:Person)").unwrap_err();
    assert!(
        matches!(err, ExecError::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_untyped_relationship_is_unsupported() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-untyped").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    let err = run_write_res(db, "CREATE (a:Person)-[]->(b:Person)").unwrap_err();
    assert!(
        matches!(err, ExecError::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_with_a_short_arrow_is_refused_as_with_empty_brackets_and_stores_nothing() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-short").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    for (short, long) in [("-->", "-[]->"), ("<--", "<-[]-"), ("--", "-[]-")] {
        let refusal = |rel: &str| {
            let src = format!("CREATE (a:Person){rel}(b:Person)");
            match run_write_res(db, &src).unwrap_err() {
                ExecError::Unsupported(text) => text.to_string(),
                other => panic!("{src}: expected Unsupported, got {other:?}"),
            }
        };
        assert_eq!(refusal(short), refusal(long), "{short}");
    }
    assert!(run(db, "MATCH (n) RETURN n").rows.is_empty());
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn plain_execute_rejects_a_write_statement() {
    // The read-only `execute` entry point must not silently run a write clause -- it has no
    // WriteTxn, so a Create/SetProp/Remove/Delete plan node must cleanly deflect, never panic.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("read-only-rejects-write").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    let parsed = parse_statement("CREATE (:Person)").expect("parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
    let physical = lower_physical(seeded, &index);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog2 = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let err = execute(
        &physical,
        &scopes,
        &topo,
        &catalog2,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap_err();
    assert!(
        matches!(err, ExecError::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
    drop(topo);
    drop(catalog2);
    drop(view);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn a_failed_write_statement_commits_nothing() {
    // A statement that references an unbound parameter fails before any mutation runs; since the
    // test harness only calls `w.commit()` on `Ok`, nothing must be durably created.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("failed-write-atomic").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    let err = run_write_res(db, "CREATE (a:Person {name: $missing})").unwrap_err();
    assert!(matches!(err, ExecError::UnknownParameter(_)));
    let rs = run(db, "MATCH (a:Person) RETURN a");
    assert_eq!(
        rs.rows.len(),
        0,
        "the failed statement must not have created anything"
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_property_value_from_a_relationship_property() {
    // A CREATE relationship's own inline property map is evaluated and stored on the edge.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-edge-prop").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    run_write(
        db,
        "CREATE (a:Person {name: 'A'})-[:KNOWS {since: 2020}]->(b:Person {name: 'B'})",
    );
    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[r:KNOWS]->(b) WHERE r.since = 2020 RETURN b.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string()]);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn storing_a_node_as_a_property_value_errors_cleanly() {
    // `SET`/`CREATE ... {x: n}` where `n` evaluates to a node has no `Value` representation --
    // must be a clean type error, never silently dropped or coerced.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("store-node-as-prop").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    w.create_node(vec![s.person], PropMap::new()).unwrap();
    w.commit().unwrap();

    let err = run_write_res(db, "MATCH (a:Person) CREATE (b:Person {ref: a})").unwrap_err();
    assert!(
        matches!(
            err,
            ExecError::Traverse(TraverseError::NotAPropertyValue(_))
        ),
        "expected NotAPropertyValue, got {err:?}"
    );
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// Regression: a downstream RETURN LIMIT/SKIP must not truncate how many rows CREATE mutates
// (review-caught BLOCKER — `Create` is an ordinary lazy operator, and `RETURN ... LIMIT` compiles
// ABOVE the write clause; without an output-side `Eager` breaker, `Limit` stops pulling `Create`
// once it has enough OUTPUT rows, silently dropping the remaining matched rows' writes).
// ============================================================================================

#[test]
fn create_with_limit_still_creates_every_matched_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-limit").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    for i in 0..3 {
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str(format!("P{i}")))]),
        )
        .unwrap();
    }
    w.commit().unwrap();

    let rs = run_write(
        db,
        "MATCH (a:Person) CREATE (b:Copy {name: a.name}) RETURN b LIMIT 1",
    );
    assert_eq!(rs.rows.len(), 1, "LIMIT still shapes the RETURN to 1 row");

    // But every one of the 3 matched rows must have been mutated -- LIMIT is a RETURN-shaping
    // clause, never a write-frontier clause.
    let copies = run(db, "MATCH (b:Copy) RETURN b.name");
    assert_eq!(
        copies.rows.len(),
        3,
        "all 3 matched rows must have created a :Copy, regardless of the RETURN's LIMIT 1"
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_with_skip_still_creates_every_matched_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-skip").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    for i in 0..3 {
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str(format!("P{i}")))]),
        )
        .unwrap();
    }
    w.commit().unwrap();

    let rs = run_write(
        db,
        "MATCH (a:Person) CREATE (b:Copy {name: a.name}) RETURN b SKIP 2",
    );
    assert_eq!(rs.rows.len(), 1, "SKIP 2 of 3 leaves 1 RETURN row");
    let copies = run(db, "MATCH (b:Copy) RETURN b.name");
    assert_eq!(
        copies.rows.len(),
        3,
        "all 3 matched rows must have created a :Copy"
    );
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// Regression + coverage gaps the review flagged: multi-row per-row correctness, empty-match
// zero-row CREATE, and `execute_write_and_commit` rolling back a partial, non-poisoning failure
// (M1 — `WriteTxn::commit` only self-protects against a *poisoned* txn; a plain executor error
// like `NotAPropertyValue` never poisons it, so a careless `commit()` after `Err` could persist a
// partial write. `execute_write_and_commit` exists specifically so a single-statement caller never
// has to make that judgment call itself).
// ============================================================================================

#[test]
fn create_over_multiple_rows_uses_each_rows_own_value() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-multi-row").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    for name in ["A", "B", "C"] {
        w.create_node(vec![s.person], props(&[(s.name, Value::Str(name.into()))]))
            .unwrap();
    }
    w.commit().unwrap();

    run_write(
        db,
        "MATCH (a:Person) CREATE (b:Copy {name: a.name + '_copy'})",
    );
    let rs = run(db, "MATCH (b:Copy) RETURN b.name");
    assert_eq!(
        strings(&rs, 0),
        vec![
            "A_copy".to_string(),
            "B_copy".to_string(),
            "C_copy".to_string()
        ],
        "each row's CREATE must use THAT row's own bound value, not a shared/stale one"
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn create_over_an_empty_match_creates_nothing_and_does_not_panic() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-empty-match").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);
    let rs = run_write(
        db,
        "MATCH (a:Person {name: 'Nobody'}) CREATE (b:Copy) RETURN b",
    );
    assert_eq!(rs.rows.len(), 0);
    let copies = run(db, "MATCH (b:Copy) RETURN b");
    assert_eq!(copies.rows.len(), 0, "nothing should have been created");
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn execute_write_and_commit_rolls_back_a_partial_nonpoisoning_failure() {
    // `CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a})`: the node-creation loop processes `x`
    // FIRST (its property is fine, so `create_node` actually runs and stages `x` in the uncommitted
    // write txn) and only THEN `y` (whose `bad: a` property evaluates to a node -- no `Value`
    // representation, `NotAPropertyValue`). This is a genuine partial write: `x` already landed
    // before the failure, and `NotAPropertyValue` is a `grax-traverse` error, not a Coordinator
    // cap/encoding failure -- it never poisons the `WriteTxn`. A caller that blindly called
    // `commit()` here would durably persist `x` despite the statement failing overall.
    // `execute_write_and_commit` must roll back instead, regardless of whether anything poisoned.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("commit-wrapper-partial").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    w.commit().unwrap();

    let err = run_write_and_commit_res(
        db,
        "MATCH (a:Person) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a})",
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            ExecError::Traverse(TraverseError::NotAPropertyValue(_))
        ),
        "expected NotAPropertyValue, got {err:?}"
    );

    // Nothing from this failed statement must be durable -- not even the successfully-staged `x`.
    let ghosts = run(db, "MATCH (g:Ghost) RETURN g");
    assert_eq!(
        ghosts.rows.len(),
        0,
        "the failed statement's partial write (x) must not have been committed"
    );
    drop(borrowed);
    owned.close().unwrap();
}

/// A closing pattern over parallel relationships, read through the write's own pending state while
/// the same statement writes.
#[test]
fn a_closing_pattern_is_read_before_the_statement_writes() {
    let target = TemporaryDatabaseTarget::reserve("close-then-create").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    schema(db);
    run_write(
        db,
        "CREATE (:Person {name: 'a'})-[:KNOWS]->(:Person {name: 'b'})",
    );
    for _ in 0..2 {
        run_write(
            db,
            "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) CREATE (a)-[:KNOWS]->(b)",
        );
    }
    let close = "MATCH (a:Person {name: 'a'})-[:KNOWS]->(b), (a)-[:KNOWS]->(b)";
    let count = |src: String| format!("{:?}", run_write(db, &src).rows);

    // Three parallel relationships: six ordered pairs of distinct ones.
    let got = count(format!("{close} CREATE (b)-[:KNOWS]->(a) RETURN count(*)"));
    assert_eq!(got, "[[Value(Int(6))]]");
    let got = count(format!(
        "{close} WITH a, b LIMIT 1 CREATE (b)-[:KNOWS]->(a) \
         WITH a, b LIMIT 1 CREATE (a)-[:LIKES]->(b) RETURN count(*)"
    ));
    assert_eq!(got, "[[Value(Int(1))]]");
    let all = run(db, "MATCH ()-[r]->() RETURN count(r)");
    assert_eq!(format!("{:?}", all.rows), "[[Value(Int(11))]]");
}
