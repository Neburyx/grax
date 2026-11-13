//! Phase 4 slice 17 gate: `PROFILE` execution + work/db-hit counter (`plan/4/phase-4-slices.md`
//! slice 17; ADR-064). Runs the full pipeline end-to-end against a real on-disk `Database`, same
//! shape as `phase4_exec.rs`, but through `execute_profile`/`execute_profile_and_commit` instead of
//! plain `execute`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use grax_core::{LabelId, MemoryGovernor, PropKeyId, PropMap, RelTypeId, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile, execute_profile_and_commit, lower_physical,
    lower_statement, parse_statement, push_down_filters, select_seed_and_order, BoundStatement,
    PhysicalParsedStatement, ProfileOutcome, ProfiledNode, Slot,
};
use grax_storage::{Catalog, Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};

struct Schema {
    person: LabelId,
    knows: RelTypeId,
    name: PropKeyId,
}

fn schema(db: &Database) -> Schema {
    let w = db.begin_write().unwrap();
    let s = Schema {
        person: w.intern_label("Person").unwrap(),
        knows: w.intern_reltype("KNOWS").unwrap(),
        name: w.intern_propkey("name").unwrap(),
    };
    w.commit().unwrap();
    s
}

fn props(pairs: &[(PropKeyId, Value)]) -> PropMap {
    pairs.iter().cloned().collect()
}

/// Bind/lower/plan `src` through the same pipeline `execute`/`execute_profile` both consume.
fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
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
    (physical, scopes)
}

fn profile_with(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    caps: Caps,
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
        caps,
    )
}

fn profile(db: &Database, src: &str) -> ProfileOutcome {
    profile_with(db, src, &HashMap::new(), Caps::default())
}

/// Every id `node`/its descendants carry, flattened.
fn flatten(node: &ProfiledNode, out: &mut Vec<ProfiledNode>) {
    out.push(node.clone());
    for c in &node.children {
        flatten(c, out);
    }
}

fn find<'a>(nodes: &'a [ProfiledNode], name: &str) -> &'a ProfiledNode {
    nodes
        .iter()
        .find(|n| n.name == name)
        .unwrap_or_else(|| panic!("no {name} node in {nodes:?}"))
}

#[test]
fn profile_executes_and_counts() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("executes").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let a = db.create_node(vec![s.person], props(&[])).unwrap();
    let b = db.create_node(vec![s.person], props(&[])).unwrap();
    let c = db.create_node(vec![s.person], props(&[])).unwrap();
    db.create_edge(a, b, s.knows, props(&[])).unwrap();
    db.create_edge(a, c, s.knows, props(&[])).unwrap();

    let outcome = profile(db, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b");
    let ProfileOutcome::Complete { result, plan } = outcome else {
        panic!("expected Complete, got {outcome:?}");
    };
    assert_eq!(result.rows.len(), 2, "a has two KNOWS neighbors");

    let mut nodes = Vec::new();
    for seg in &plan.segments {
        flatten(seg, &mut nodes);
    }
    let expand = find(&nodes, "Expand");
    assert_eq!(
        expand.rows, 2,
        "Expand produced 2 rows, matching the result"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// A neighbor whose edge is already on the used-edge trail is a "db-hit" the `Expand` examines but
/// does not emit as a row — `work` must exceed `rows` for that node, exactly like the unit-level
/// `grax-traverse` test, but proven end-to-end through the query layer this time.
#[test]
fn profile_rows_and_work() {
    // Case 1: a single directed edge a→b — one adjacency entry examined, one row, no skip.
    let authority1 = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("rows-and-work-1").unwrap(),
    );
    let owned1 =
        OwnedTemporaryDatabase::create(&authority1, |path| Database::create(path)).unwrap();
    let borrowed1 = owned1.borrow();
    let db1 = borrowed1.handle();
    let s1 = schema(db1);
    let a1 = db1.create_node(vec![s1.person], props(&[])).unwrap();
    let b1 = db1.create_node(vec![s1.person], props(&[])).unwrap();
    db1.create_edge(a1, b1, s1.knows, props(&[])).unwrap();

    let outcome = profile(db1, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b");
    let ProfileOutcome::Complete { plan, .. } = outcome else {
        panic!("expected Complete");
    };
    let mut nodes = Vec::new();
    for seg in &plan.segments {
        flatten(seg, &mut nodes);
    }
    let expand = find(&nodes, "Expand");
    assert_eq!(expand.rows, 1);
    // 1 (the adjacency entry `Expand` itself examines) + 1 (the residual `Filter` checking `b`'s
    // `Person` label, folded into the same `PlanNode` group as `Expand` — `render_plan` shows the
    // scan/expand and its inline residual check as one fused node, and `ProfiledNode::work` sums
    // every id in that group, so this total correctly reflects both steps' storage cost, not just
    // the adjacency scan's).
    assert_eq!(
        expand.work, 2,
        "one adjacency entry + one residual label check, one row, no skip here"
    );
    drop(borrowed1);
    owned1.close().unwrap();

    // Case 2: a-b-c(-a) two-hop `Both` walk that must skip reusing the first hop's own edge
    // (ADR-040 whole-pattern uniqueness) — that skip is counted as work without producing a row.
    let authority2 = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("rows-and-work-2").unwrap(),
    );
    let owned2 =
        OwnedTemporaryDatabase::create(&authority2, |path| Database::create(path)).unwrap();
    let borrowed2 = owned2.borrow();
    let db2 = borrowed2.handle();
    let s2 = schema(db2);
    let a2 = db2.create_node(vec![s2.person], props(&[])).unwrap();
    let b2 = db2.create_node(vec![s2.person], props(&[])).unwrap();
    db2.create_edge(a2, b2, s2.knows, props(&[])).unwrap();

    let outcome2 = profile(
        db2,
        "MATCH (a:Person)-[:KNOWS]-(b:Person)-[:KNOWS]-(c:Person) RETURN c",
    );
    let ProfileOutcome::Complete { plan: plan2, .. } = outcome2 else {
        panic!("expected Complete");
    };
    let mut nodes2 = Vec::new();
    for seg in &plan2.segments {
        flatten(seg, &mut nodes2);
    }
    let expands: Vec<_> = nodes2.iter().filter(|n| n.name == "Expand").collect();
    let total_work: u64 = expands.iter().map(|n| n.work).sum();
    let total_rows: u64 = expands.iter().map(|n| n.rows).sum();
    assert!(
        total_work > total_rows,
        "the reused-edge skip must be counted as work without a row: work={total_work} rows={total_rows}"
    );

    drop(borrowed2);
    owned2.close().unwrap();
}

/// `PROFILE CREATE (...)` performs and auto-commits the write, exactly like a bare statement
/// (ADR-064) — `execute_profile_and_commit` is the entrypoint that owns that lifecycle.
#[test]
fn profile_create_performs_and_auto_commits_the_write() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-commits").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);

    let (physical, scopes) = plan(db, "CREATE (:Person {name: 'Ada'})");
    let write = db.begin_write().unwrap();
    let outcome = execute_profile_and_commit(
        &physical,
        &scopes,
        write,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    );
    assert!(
        matches!(outcome, ProfileOutcome::Complete { .. }),
        "expected Complete, got {outcome:?}"
    );

    // Read back on a fresh snapshot: the node must be durably committed.
    let rows = execute(
        &plan(db, "MATCH (p:Person) RETURN p.name").0,
        &plan(db, "MATCH (p:Person) RETURN p.name").1,
        &StoreProductTopology::new(db.snapshot_read().unwrap()),
        &db.catalog().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    )
    .expect("read back ok");
    assert_eq!(rows.rows.len(), 1);
    match &rows.rows[0][0] {
        ResultCell::Value(Value::Str(name)) => assert_eq!(name, "Ada"),
        other => panic!("expected a name string, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

/// `execute_profile`'s throwaway first compile pass and its real second pass both call
/// `WriteTxn::intern_label`/`intern_propkey` for a name neither compile has seen committed yet —
/// verifies that double-interning (execute_profile's own doc: safe but not perfectly idempotent
/// bookkeeping-wise) still lands on the *same* id both times and the write commits exactly the one
/// intended node, not two, not a stale/wrong id.
#[test]
fn profile_create_interns_a_never_before_committed_name_exactly_once_in_effect() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-new-name").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // `:BrandNewLabel`/`brandNewProp` exist nowhere in the catalog before this statement runs.
    let (physical, scopes) = plan(db, "CREATE (:BrandNewLabel {brandNewProp: 1})");
    let write = db.begin_write().unwrap();
    let outcome = execute_profile_and_commit(
        &physical,
        &scopes,
        write,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    );
    assert!(
        matches!(outcome, ProfileOutcome::Complete { .. }),
        "expected Complete, got {outcome:?}"
    );

    let catalog = db.catalog().unwrap();
    assert!(
        catalog.label_id("BrandNewLabel").unwrap().is_some(),
        "the label must be durably interned exactly once, under one stable id"
    );

    let rows = execute(
        &plan(db, "MATCH (n:BrandNewLabel) RETURN n.brandNewProp").0,
        &plan(db, "MATCH (n:BrandNewLabel) RETURN n.brandNewProp").1,
        &StoreProductTopology::new(db.snapshot_read().unwrap()),
        &db.catalog().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    )
    .expect("read back ok");
    assert_eq!(
        rows.rows.len(),
        1,
        "exactly one node was created, not two from the double compile pass"
    );
    match &rows.rows[0][0] {
        ResultCell::Value(Value::Int(1)) => {}
        other => panic!("expected Int(1), got {other:?}"),
    }

    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// ADR-064: "a run that trips the resource contract yields a partial profile + the error" — a
/// `max_rows` breach mid-drive must still hand back a real, populated plan (rows/work already
/// accumulated before the failure), not an empty one.
#[test]
fn profile_on_a_resource_cap_breach_yields_a_partial_profile_and_the_error() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("partial").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let a = db.create_node(vec![s.person], props(&[])).unwrap();
    for _ in 0..5 {
        let leaf = db.create_node(vec![s.person], props(&[])).unwrap();
        db.create_edge(a, leaf, s.knows, props(&[])).unwrap();
    }

    let caps = Caps {
        max_rows: 2,
        ..Caps::default()
    };
    let outcome = profile_with(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b",
        &HashMap::new(),
        caps,
    );
    let ProfileOutcome::Partial { plan, error } = outcome else {
        panic!("expected Partial, got {outcome:?}");
    };
    assert!(matches!(
        error,
        grax_query::ExecError::Traverse(TraverseError::Cap("max_rows"))
    ));
    let mut nodes = Vec::new();
    for seg in &plan.segments {
        flatten(seg, &mut nodes);
    }
    let expand = find(&nodes, "Expand");
    assert!(
        expand.rows > 0,
        "the partial profile must reflect rows produced before the cap tripped, got {}",
        expand.rows
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// A statement with no successfully-compiled operator tree at all (an unknown parameter) has no
/// profile to report — `Failed`, not `Partial`.
#[test]
fn profile_on_an_unbound_parameter_is_failed_with_no_plan() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unbound-param").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);

    let outcome = profile(db, "RETURN $missing");
    assert!(
        matches!(
            outcome,
            ProfileOutcome::Failed(grax_query::ExecError::UnknownParameter(_))
        ),
        "expected Failed(UnknownParameter), got {outcome:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// DDL has no operator tree to profile — `execute_profile` rejects it the same way `execute` does.
#[test]
fn profile_on_ddl_is_failed() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ddl-failed").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);

    let outcome = profile(db, "CREATE INDEX ON :Person(name)");
    assert!(
        matches!(outcome, ProfileOutcome::Failed(_)),
        "expected Failed, got {outcome:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// `execute_profile`'s result rows must match plain `execute`'s, byte-for-byte — profiling must
/// never change query semantics, only annotate them.
#[test]
fn profile_result_matches_plain_execute() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("matches-plain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let a = db
        .create_node(vec![s.person], props(&[(s.name, Value::Str("Ada".into()))]))
        .unwrap();
    let b = db
        .create_node(vec![s.person], props(&[(s.name, Value::Str("Bo".into()))]))
        .unwrap();
    db.create_edge(a, b, s.knows, props(&[])).unwrap();

    let src = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name";
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);

    let plain = execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .expect("plain execute ok");

    let outcome = execute_profile(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    );
    let ProfileOutcome::Complete { result, .. } = outcome else {
        panic!("expected Complete");
    };
    assert_eq!(plain.columns, result.columns);
    assert_eq!(format!("{:?}", plain.rows), format!("{:?}", result.rows));

    drop(catalog);
    drop(topo);
    drop(borrowed);
    owned.close().unwrap();
}

/// The root `PlanNode`'s `rows` must equal the actual result row count — `MaterializeResults`
/// hydrates every surviving row without dropping any, and the root is whatever feeds it.
#[test]
fn profile_root_node_rows_matches_result_row_count() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("root-rows").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let a = db.create_node(vec![s.person], props(&[])).unwrap();
    for _ in 0..4 {
        let leaf = db.create_node(vec![s.person], props(&[])).unwrap();
        db.create_edge(a, leaf, s.knows, props(&[])).unwrap();
    }

    let outcome = profile(db, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b");
    let ProfileOutcome::Complete { result, plan } = outcome else {
        panic!("expected Complete");
    };
    assert_eq!(plan.segments.len(), 1);
    assert_eq!(plan.segments[0].rows as usize, result.rows.len());

    drop(borrowed);
    owned.close().unwrap();
}

/// A named variable-length relationship's conversion (`crate::physical::EdgeOrder`-driven
/// `grax_traverse::Project`) is the var-length node's group's last id, so its reported `rows` must
/// still equal the materialized row count -- and, distinctly, that id must be `maybe_timed`, or
/// `annotate_node` would read zero elapsed time from it. The white-box compiler unit test in
/// `execute.rs` proves the id/group *counts* are right; it cannot see an untimed-but-otherwise-
/// correct conversion, since that bug changes no id or count, only the reported duration. This is
/// the one test in the whole matrix that can catch it.
#[test]
fn profile_named_var_length_reports_rows_and_nonzero_time() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-profile-timed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let a = db
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = db.create_node(vec![s.person], props(&[])).unwrap();
    let c = db.create_node(vec![s.person], props(&[])).unwrap();
    db.create_edge(a, b, s.knows, props(&[])).unwrap();
    db.create_edge(b, c, s.knows, props(&[])).unwrap();

    let outcome = profile(
        db,
        "MATCH (a:Person {name:'A'})-[p:KNOWS*1..2]->(b) RETURN p",
    );
    let ProfileOutcome::Complete { result, plan } = outcome else {
        panic!("expected Complete");
    };
    assert_eq!(result.rows.len(), 2, "one-hop and two-hop rows");

    let mut nodes = Vec::new();
    for seg in &plan.segments {
        flatten(seg, &mut nodes);
    }
    let var_length = find(&nodes, "VarLengthExpand");
    assert_eq!(
        var_length.rows as usize,
        result.rows.len(),
        "the named node's reported rows must equal the materialized row count"
    );
    assert!(
        var_length.time_coarse > Duration::ZERO,
        "an untimed conversion would silently report zero elapsed time for this node"
    );

    drop(borrowed);
    owned.close().unwrap();
}
