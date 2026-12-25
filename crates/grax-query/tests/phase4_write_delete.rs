//! Phase 4 slice 15c gate: `DELETE`/`DETACH DELETE` execution + write caps + atomicity closeout.
//! Runs end-to-end against a real on-disk `Database` through
//! [`execute_write_and_commit`], like `phase4_write.rs`/`phase4_write_set.rs` (slices 15a/15b).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{LabelId, MemoryGovernor, PropKeyId, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write_and_commit, lower_physical, lower_statement,
    parse_statement, push_down_filters, select_seed_and_order, BindError, BoundStatement,
    ExecError, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};

struct Schema {
    person: LabelId,
    name: PropKeyId,
}

fn schema(db: &Database) -> Schema {
    let w = db.begin_write().unwrap();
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

fn run_write_res(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    run_write_with(db, src, &HashMap::new())
}

fn run_write_with(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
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

fn run_write(db: &Database, src: &str) -> ResultSet {
    run_write_res(db, src).expect("write execution ok")
}

fn run(db: &Database, src: &str) -> ResultSet {
    run_res(db, src, &HashMap::new()).expect("read execution ok")
}

fn run_res(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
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
        params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn strings(rs: &ResultSet, c: usize) -> Vec<String> {
    let mut out: Vec<String> = rs
        .rows
        .iter()
        .map(|row| match &row[c] {
            ResultCell::Value(Value::Str(s)) => s.clone(),
            other => panic!("expected Str, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn with_db(tag: &str, f: impl FnOnce(&Database, &Schema)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    f(db, &s);
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// 1. Plain DELETE.
// ============================================================================================

#[test]
fn delete_a_node_with_no_edges() {
    with_db("delete-plain", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();

        run_write(db, "MATCH (a:Person) DELETE a");
        let rs = run(db, "MATCH (a:Person) RETURN a");
        assert_eq!(rs.rows.len(), 0);
    });
}

#[test]
fn delete_a_node_with_edges_without_detach_errors() {
    with_db("delete-dangling", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        let err = run_write_res(db, "MATCH (a:Person {name: 'A'}) DELETE a").unwrap_err();
        assert!(
            matches!(err, ExecError::Traverse(TraverseError::NodeHasEdges(_))),
            "expected NodeHasEdges, got {err:?}"
        );
        // Nothing must have been deleted -- the statement failed and rolled back.
        let rs = run(db, "MATCH (a:Person) RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A".to_string(), "B".to_string()]);
    });
}

// ============================================================================================
// 2. DETACH DELETE.
// ============================================================================================

#[test]
fn detach_delete_removes_the_node_and_its_edges() {
    with_db("detach-delete", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        run_write(db, "MATCH (a:Person {name: 'A'}) DETACH DELETE a");

        let rs = run(db, "MATCH (a:Person) RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["B".to_string()], "only A is gone");
        let edges = run(db, "MATCH ()-[r:KNOWS]->() RETURN r");
        assert_eq!(edges.rows.len(), 0, "the edge must be gone too");
    });
}

// ============================================================================================
// 3. Deleting a relationship directly, and the edges-before-nodes ordering within one clause.
// ============================================================================================

#[test]
fn delete_a_relationship_directly() {
    with_db("delete-edge", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        run_write(db, "MATCH (a)-[r:KNOWS]->(b) DELETE r");
        let edges = run(db, "MATCH ()-[r:KNOWS]->() RETURN r");
        assert_eq!(edges.rows.len(), 0);
        // Both nodes survive -- only the relationship was targeted.
        let rs = run(db, "MATCH (a:Person) RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A".to_string(), "B".to_string()]);
    });
}

#[test]
fn delete_nodes_and_their_own_relationship_in_one_clause() {
    // `DELETE a, r, b` (no DETACH): if items were deleted in WRITTEN order, deleting `a` before `r`
    // would hit NodeHasEdges (a still has edge r at that point). The operator must delete edges
    // before nodes regardless of the clause's own item order.
    with_db("delete-nodes-and-edge", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        run_write(db, "MATCH (a)-[r:KNOWS]->(b) DELETE a, r, b");
        let rs = run(db, "MATCH (a:Person) RETURN a");
        assert_eq!(rs.rows.len(), 0);
    });
}

#[test]
fn delete_across_two_rows_of_the_same_node_deletes_edges_before_any_rows_node() {
    // `a` has TWO outgoing edges, so `MATCH (a)-[r]->(_) DELETE r, a` matches TWO rows, each
    // binding the SAME node `a` alongside a DIFFERENT edge. Bucketing "edges before nodes" only
    // *within* one row (rather than across the whole statement) would delete `a` in row 1's own
    // bucket while row 2's edge is still attached -- NodeHasEdges, rolling back the whole
    // statement -- even though real Cypher accepts this (both edges are gone by the time either
    // row's node-delete actually needs to run).
    with_db("delete-cross-row-node", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(x:Person {name: 'X'}), \
             (a)-[:KNOWS]->(y:Person {name: 'Y'})",
        );
        run_write(db, "MATCH (a:Person {name: 'A'})-[r]->(_) DELETE r, a");

        let remaining = run(db, "MATCH (n:Person) RETURN n.name");
        assert_eq!(
            strings(&remaining, 0),
            vec!["X".to_string(), "Y".to_string()],
            "a must be gone; x/y (never DELETE targets themselves) must survive"
        );
        let edges = run(db, "MATCH ()-[r:KNOWS]->() RETURN r");
        assert_eq!(edges.rows.len(), 0, "both of a's edges must be gone");
    });
}

#[test]
fn deleting_the_same_edge_twice_via_an_undirected_match_is_not_an_error() {
    // An undirected `-[r]-` naturally produces one row per direction, both binding the SAME edge
    // id -- so this DELETE calls delete_edge(r) twice across the two buffered rows. The storage
    // primitive itself errors on a second delete (MissingEdge); the operator must swallow exactly
    // that case to match real Cypher's idempotent-delete semantics.
    with_db("delete-undirected-dup", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        run_write(db, "MATCH (a)-[r:KNOWS]-(b) DELETE r");
        let edges = run(db, "MATCH ()-[r:KNOWS]-() RETURN r");
        assert_eq!(edges.rows.len(), 0);
    });
}

// ============================================================================================
// 4. LIMIT/SKIP regression guard (same double-Eager class as 15a/15b).
// ============================================================================================

#[test]
fn delete_with_limit_still_deletes_every_matched_row() {
    with_db("delete-limit", |db, s| {
        let w = db.begin_write().unwrap();
        for name in ["A", "B", "C"] {
            w.create_node(vec![s.person], props(&[(s.name, Value::Str(name.into()))]))
                .unwrap();
        }
        w.commit().unwrap();

        let rs = run_write(db, "MATCH (a:Person) DELETE a RETURN 1 LIMIT 1");
        assert_eq!(rs.rows.len(), 1, "LIMIT still shapes the RETURN to 1 row");

        let remaining = run(db, "MATCH (a:Person) RETURN a");
        assert_eq!(
            remaining.rows.len(),
            0,
            "all 3 matched rows must have been deleted, regardless of RETURN's LIMIT 1"
        );
    });
}

// ============================================================================================
// 5. Robustness: a DELETE target that is not an entity.
// ============================================================================================

#[test]
fn delete_a_non_entity_target_errors_cleanly() {
    with_db("delete-non-entity", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();

        let err = run_write_res(db, "MATCH (a:Person) WITH a.name AS n DELETE n").unwrap_err();
        assert!(
            matches!(err, ExecError::Traverse(TraverseError::NotAnEntity(_))),
            "expected NotAnEntity, got {err:?}"
        );
    });
}

// ============================================================================================
// 6. Atomicity closeout: a mid-statement failure rolls back everything, DELETE-specific case.
// ============================================================================================

#[test]
fn write_stmts_atomic_delete_specific_case() {
    // Two independent :Person nodes matched in one statement; the first item deletes cleanly, the
    // second has a dangling edge (no DETACH) and errors. The whole statement -- including the
    // FIRST item's already-applied deletion -- must roll back; nothing may be durably deleted.
    with_db("delete-atomic", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("Solo".into()))]),
        )
        .unwrap();
        w.commit().unwrap();
        run_write(
            db,
            "CREATE (a:Person {name: 'Linked'})-[:KNOWS]->(b:Person {name: 'B'})",
        );

        // MATCH order: Solo is matched (and deletable) in the same statement as Linked (which is
        // NOT detachable -- it still has an edge to b). `Linked` sorts before `Solo` alphabetically
        // is irrelevant; the point is one row succeeds internally before the failing row is hit.
        let err = run_write_res(db, "MATCH (a:Person) DELETE a").unwrap_err();
        assert!(matches!(
            err,
            ExecError::Traverse(TraverseError::NodeHasEdges(_))
        ));

        // Nothing must have been deleted -- not even Solo, whose own deletion had no dangling-edge
        // problem and would have succeeded as an isolated statement.
        let rs = run(db, "MATCH (a:Person) RETURN a.name");
        assert_eq!(
            strings(&rs, 0),
            vec!["B".to_string(), "Linked".to_string(), "Solo".to_string()],
            "the whole statement must roll back, including Solo's otherwise-valid deletion"
        );
    });
}

// ============================================================================================
// 7. Write caps: WriteLimits are enforced end-to-end through the query layer, not just storage.
// ============================================================================================

#[test]
fn write_statement_limits_max_write_mutations() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-limits-mutations").unwrap(),
    );
    // Generous enough that schema()'s own setup (a couple of intern calls, a handful of mutations)
    // fits comfortably, but far below what a 10-node CREATE batch costs -- so the cap trips inside
    // the statement under test, never during fixture setup.
    let limits = WriteLimits {
        max_write_mutations: 20,
        ..Default::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);

    let batch: String = (0..10)
        .map(|i| format!("CREATE (:Person {{name: 'P{i}'}}) "))
        .collect();
    let err = run_write_res(db, &batch).unwrap_err();
    // Strict on purpose (not `|| ExecError::Storage(_)`): every Coordinator cap breach must surface
    // through the structured `TraverseError::WriteTooLarge`, via `map_write_error` -- a looser
    // assertion here is exactly what let the interning-path gap (fixed below) go undetected.
    assert!(
        matches!(err, ExecError::Traverse(TraverseError::WriteTooLarge(_))),
        "expected a structured WriteTooLarge error, got {err:?}"
    );

    let rs = run(db, "MATCH (a:Person) RETURN a");
    assert_eq!(
        rs.rows.len(),
        0,
        "a capped-out statement must commit nothing"
    );
    let _ = s;
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn write_statement_limits_max_detach_relationships() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-limits-detach").unwrap(),
    );
    let limits = WriteLimits {
        max_detach_relationships: 2,
        ..Default::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _s = schema(db);

    run_write(
        db,
        "CREATE (a:Person {name: 'Hub'}), (b1:Person {name: 'B1'}), (b2:Person {name: 'B2'}), \
         (b3:Person {name: 'B3'}), (a)-[:KNOWS]->(b1), (a)-[:KNOWS]->(b2), (a)-[:KNOWS]->(b3)",
    );

    // Hub has 3 distinct relationships, over the cap of 2 -- DETACH DELETE must refuse cleanly
    // (preflighted, before any mutation) rather than partially detaching.
    let err = run_write_res(db, "MATCH (a:Person {name: 'Hub'}) DETACH DELETE a").unwrap_err();
    // Strict on purpose (not `|| ExecError::Storage(_)`): every Coordinator cap breach must surface
    // through the structured `TraverseError::WriteTooLarge`, via `map_write_error` -- a looser
    // assertion here is exactly what let the interning-path gap (fixed below) go undetected.
    assert!(
        matches!(err, ExecError::Traverse(TraverseError::WriteTooLarge(_))),
        "expected a structured WriteTooLarge error, got {err:?}"
    );

    let rs = run(db, "MATCH (a:Person {name: 'Hub'}) RETURN a");
    assert_eq!(
        rs.rows.len(),
        1,
        "Hub must still exist -- the detach never ran"
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn write_statement_limits_trip_cleanly_during_name_interning() {
    // Review-caught: `resolve_label`/`resolve_rel_type`/`resolve_prop_key` intern via the SAME
    // WriteTxn (execution-time interning), and interning is itself a chargeable mutation the
    // Coordinator can refuse over-cap -- but a bare `?` on `StorageError` converts through
    // `ExecError`'s generic `#[from]` impl, not through `map_write_error`, so a cap breach that
    // happens to land on an intern call (rather than a later create_node/create_edge) used to
    // surface as the untyped `ExecError::Storage` while every OTHER cap breach surfaces the
    // structured `ExecError::Traverse(TraverseError::WriteTooLarge(_))`. A single never-before-seen
    // label costs 2 mutations to intern (LABEL_FWD + LABEL_REV) -- comfortably over a cap of 1, and
    // interning happens at COMPILE time (before `create_node` is ever called), so this cap breach
    // is guaranteed to originate from the interning path, not a later Coordinator call.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-limits-interning").unwrap(),
    );
    let limits = WriteLimits {
        max_write_mutations: 1,
        ..Default::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let err = run_write_res(db, "CREATE (:NeverSeenGhostLabel)").unwrap_err();
    assert!(
        matches!(err, ExecError::Traverse(TraverseError::WriteTooLarge(_))),
        "expected a structured WriteTooLarge error from the interning path, got {err:?}"
    );

    let rs = run(db, "MATCH (n:NeverSeenGhostLabel) RETURN n");
    assert_eq!(
        rs.rows.len(),
        0,
        "a capped-out statement must commit nothing"
    );
    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// `ORDER BY` reads the names a projection introduces, also after an aggregate.
// ================================================================================================

/// `(k1 {w:1})-[{w:2}]->(k20)` and `(k2 {w:2})-[{w:1}]->(k10)`.
fn with_two_pairs(tag: &str, check: impl FnOnce(&Database)) {
    with_db(tag, |db, _| {
        let w = db.begin_write().unwrap();
        let p = w.intern_label("P").unwrap();
        let r = w.intern_reltype("R").unwrap();
        let k = w.intern_propkey("k").unwrap();
        let weight = w.intern_propkey("w").unwrap();
        w.intern_propkey("hit").unwrap();
        for (from, from_w, edge_w, to) in [(1, 1, 2, 20), (2, 2, 1, 10)] {
            let a = w
                .create_node(
                    vec![p],
                    props(&[(k, Value::Int(from)), (weight, Value::Int(from_w))]),
                )
                .unwrap();
            let b = w
                .create_node(vec![p], props(&[(k, Value::Int(to))]))
                .unwrap();
            w.create_edge(a, b, r, props(&[(weight, Value::Int(edge_w))]))
                .unwrap();
        }
        w.commit().unwrap();
        check(db);
    });
}

fn int_rows(rs: &ResultSet) -> Vec<Vec<i64>> {
    rs.rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| match cell {
                    ResultCell::Value(Value::Int(n)) => *n,
                    other => panic!("expected Int, got {other:?}"),
                })
                .collect()
        })
        .collect()
}

const RENAMED: &str = "MATCH (a:P)-[:R]->(b:P) WITH b AS a, a.k AS x, count(*) AS c \
                       ORDER BY a.k";

#[test]
fn order_by_after_aggregate_reads_the_new_names() {
    with_two_pairs("order-renamed-read", |db| {
        let rows = |src: &str| int_rows(&run(db, src));
        assert_eq!(
            rows(&format!("{RENAMED} LIMIT 1 RETURN a.k, x")),
            vec![vec![10, 2]]
        );
        assert_eq!(
            rows(&format!("{RENAMED} SKIP 1 LIMIT 1 RETURN a.k, x")),
            vec![vec![20, 1]]
        );
        assert_eq!(
            rows(&format!("{RENAMED} DESC WHERE x > 0 RETURN a.k")),
            vec![vec![20], vec![10]]
        );
        assert_eq!(
            rows(
                "MATCH (a:P)-[:R]->(b:P) RETURN a.k AS y, b.k AS z, count(*) AS c \
                 ORDER BY y + z"
            ),
            vec![vec![2, 10, 1], vec![1, 20, 1]]
        );
        assert_eq!(
            rows("MATCH (a:P)-[:R]->(b:P) WITH b AS a, a AS b, count(*) AS c ORDER BY a.k RETURN b.k"),
            vec![vec![2], vec![1]]
        );
        let rs = run(
            db,
            "MATCH (a:P)-[:R]->(b:P) RETURN b AS a, a.k AS x, count(*) AS c ORDER BY a.k",
        );
        let xs: Vec<i64> = rs
            .rows
            .iter()
            .map(|row| match &row[1] {
                ResultCell::Value(Value::Int(n)) => *n,
                other => panic!("expected Int, got {other:?}"),
            })
            .collect();
        assert_eq!(xs, vec![2, 1]);
        assert_eq!(
            rows(
                "MATCH (a:P)-[:R]->(b:P) WITH DISTINCT b AS a, a.k AS x, count(a) AS c \
                 ORDER BY count(a), a.k RETURN x"
            ),
            vec![vec![2], vec![1]]
        );
    });
}

#[test]
fn a_projection_without_aggregate_and_a_following_where_read_the_new_names() {
    with_two_pairs("order-renamed-control", |db| {
        let rows = |src: &str| int_rows(&run(db, src));
        for distinct in ["", "DISTINCT "] {
            assert_eq!(
                rows(&format!(
                    "MATCH (a:P)-[:R]->(b:P) WITH {distinct}b AS a, a.k AS x \
                     ORDER BY a.k LIMIT 1 RETURN a.k, x"
                )),
                vec![vec![10, 2]]
            );
        }
        assert_eq!(
            rows("MATCH (a:P)-[:R]->(b:P) WITH b AS a, a.k AS x WHERE a.k = 10 RETURN x"),
            vec![vec![2]]
        );
        assert_eq!(
            rows(&format!("{RENAMED} WHERE a.k = 10 RETURN x")),
            vec![vec![2]]
        );
        assert!(rows(&format!("{RENAMED} LIMIT 1 WHERE a.k = 20 RETURN x")).is_empty());
    });
}

#[test]
fn set_after_a_sorted_aggregate_marks_the_first_by_the_new_name() {
    with_two_pairs("order-renamed-set", |db| {
        run_write(db, &format!("{RENAMED} LIMIT 1 SET a.hit = true"));
        let rs = run(db, "MATCH (n:P) WHERE n.hit = true RETURN n.k");
        assert_eq!(int_rows(&rs), vec![vec![10]]);
    });
}

#[test]
fn delete_after_a_sorted_aggregate_removes_the_first_by_the_new_name() {
    with_two_pairs("order-renamed-delete", |db| {
        run_write(
            db,
            "MATCH (a:P)-[r:R]->(:P) WITH r AS a, a.w AS x, count(*) AS c \
             ORDER BY a.w LIMIT 1 DELETE a",
        );
        let rs = run(db, "MATCH (:P)-[r:R]->(:P) RETURN r.w");
        assert_eq!(int_rows(&rs), vec![vec![2]]);
    });
}

#[test]
fn detach_delete_after_a_sorted_aggregate_removes_the_first_by_the_new_name() {
    with_two_pairs("order-renamed-detach", |db| {
        run_write(db, &format!("{RENAMED} LIMIT 1 DETACH DELETE a"));
        let mut left = int_rows(&run(db, "MATCH (n:P) RETURN n.k"));
        left.sort();
        assert_eq!(left, vec![vec![1], vec![2], vec![20]]);
    });
}

#[test]
fn an_aggregating_sort_key_that_mixes_old_and_new_names_is_refused() {
    with_two_pairs("order-renamed-mixed", |db| {
        for src in [
            "MATCH (a:P)-[:R]->(b:P) WITH b AS a, count(*) AS c \
             ORDER BY a.k + count(*) LIMIT 1 DETACH DELETE a",
            "MATCH (a:P)-[:R]->(b:P) RETURN b AS a, a.k AS y, count(*) AS c \
             ORDER BY a.k + b.k",
        ] {
            let res = run_write_res(db, src);
            assert!(matches!(res, Err(ExecError::Unsupported(_))), "{res:?}");
        }
        assert_eq!(int_rows(&run(db, "MATCH (n:P) RETURN n.k")).len(), 4);
    });
}

#[test]
fn a_sort_key_written_as_an_item_sorts_by_that_item_where_its_alias_reuses_a_name() {
    with_two_pairs("order-item-key", |db| {
        let first = |src: &str| {
            let rs = run(db, src);
            rs.rows
                .iter()
                .map(|row| match &row[0] {
                    ResultCell::Value(Value::Int(n)) => *n,
                    other => panic!("expected Int, got {other:?}"),
                })
                .collect::<Vec<_>>()
        };
        for count in ["", ", count(*) AS c"] {
            let src = format!("MATCH (a:P)-[:R]->(:P) RETURN a.k AS a{count} ORDER BY a.k DESC");
            assert_eq!(first(&src), vec![2, 1], "{src}");
            let src = format!(
                "MATCH (a:P)-[:R]->(:P) RETURN a.k AS y, a.w AS a{count} ORDER BY a.k DESC"
            );
            assert_eq!(first(&src), vec![2, 1], "{src}");
        }
        assert_eq!(
            first(
                "MATCH (a:P)-[:R]->(b:P) RETURN a.k + b.k AS y, b AS a, count(*) AS c \
                 ORDER BY a.k + b.k"
            ),
            vec![12, 21]
        );
    });
}

#[test]
fn a_limit_before_a_write_sorts_by_the_item_whose_alias_reuses_a_name() {
    for count in ["", ", count(*) AS c"] {
        with_two_pairs("order-item-limit", |db| {
            run_write(
                db,
                &format!(
                    "MATCH (a:P)-[:R]->(:P) WITH a.k AS a{count} ORDER BY a.k DESC LIMIT 1 \
                     CREATE (:P {{k: a + 100}})"
                ),
            );
            let rs = run(db, "MATCH (n:P) WHERE n.k > 100 RETURN n.k");
            assert_eq!(int_rows(&rs), vec![vec![102]], "{count}");
        });
    }
}

#[test]
fn a_key_taking_a_property_from_a_computed_alias_fails_before_the_write() {
    with_two_pairs("order-hidden-take", |db| {
        for key in ["a.k + 1", "a.w", "0 - a.k"] {
            let res = run_write_res(
                db,
                &format!(
                    "MATCH (a:P)-[:R]->(:P) WITH a.k AS a, count(*) AS c ORDER BY {key} LIMIT 1 \
                     CREATE (:P {{k: a + 100}})"
                ),
            );
            assert!(is_type_error(&res), "{key}: {res:?}");
        }
        assert_eq!(int_rows(&run(db, "MATCH (n:P) RETURN n.k")).len(), 4);
    });
}

#[test]
fn a_key_taking_a_property_from_a_computed_alias_fails_without_an_aggregate_too() {
    with_two_pairs("order-hidden-plain", |db| {
        let pairs = "MATCH (a:P)-[:R]->(b:P)";
        for distinct in ["", "DISTINCT "] {
            for key in ["a.k + 1", "a.w", "[a.k]", "a.k IS NULL", "a:P"] {
                let read = format!("{pairs} RETURN {distinct}a.k AS a ORDER BY {key}");
                let res = run_res(db, &read, &HashMap::new());
                assert!(is_type_error(&res), "{read}: {res:?}");
                let write = format!(
                    "{pairs} WITH {distinct}a.k AS a ORDER BY {key} LIMIT 1 \
                     CREATE (:P {{k: a + 100}})"
                );
                let res = run_write_res(db, &write);
                assert!(is_type_error(&res), "{write}: {res:?}");
            }
        }
        // Written as an item, but `a` now means the old `b`, so `b.k` would read the new `b`.
        let res = run_write_res(
            db,
            &format!(
                "{pairs} WITH b AS a, a.k AS b, b.k + a.k AS s ORDER BY b.k + a.k LIMIT 1 \
                 CREATE (:P {{k: s}})"
            ),
        );
        assert!(
            matches!(&res, Err(ExecError::HiddenSortName(name)) if name == "b"),
            "{res:?}"
        );
        assert_eq!(int_rows(&run(db, "MATCH (n:P) RETURN n.k")).len(), 4);

        // The new value itself may be sorted on.
        let rs = run(db, &format!("{pairs} RETURN a.k AS a ORDER BY 0 - a"));
        assert_eq!(int_rows(&rs), vec![vec![2], vec![1]]);
    });
}

#[test]
fn a_key_written_as_an_item_over_a_reused_alias_sorts_by_the_item() {
    for count in ["", ", count(*) AS c"] {
        with_two_pairs("order-item-chain", |db| {
            let rs = run(
                db,
                &format!(
                    "MATCH (a:P)-[:R]->(:P) WITH a.k AS x WITH 0 - x AS x{count} \
                     ORDER BY 0 - x LIMIT 1 RETURN x"
                ),
            );
            // The item's value is `0 - (old x)`: -2 sorts before -1.
            assert_eq!(int_rows(&rs), vec![vec![-2]], "{count}");
        });
    }
}

fn is_type_error(res: &Result<ResultSet, ExecError>) -> bool {
    matches!(res, Err(ExecError::Traverse(TraverseError::OperandType(_))))
}

fn nodes(db: &Database) -> usize {
    run(db, "MATCH (n:P) RETURN n.k").rows.len()
}

/// Each kind of value a name can hold, and whether a property can be taken from it.
const KINDS: [(&str, bool); 6] = [
    ("a", true),
    ("e", true),
    ("properties(a)", true),
    ("a.nope", true),
    ("a.k", false),
    ("[a.k]", false),
];

const BASE: &str = "MATCH (a:P)-[e:R]->(:P)";

/// Sorting clauses over `v` (holding `value`), each ending where a write or `RETURN` may follow.
fn sorted_withs(value: &str) -> Vec<String> {
    vec![
        format!("{BASE} WITH {value} AS v WITH v ORDER BY v.w"),
        format!("{BASE} WITH {value} AS v WITH DISTINCT v ORDER BY v.w"),
        format!("{BASE} WITH {value} AS v WITH v, count(*) AS c ORDER BY v.w"),
        format!("{BASE} WITH {value} AS v WITH v.w AS y, v ORDER BY v.w"),
        format!("{BASE} WITH {value} AS v WITH v.w AS v ORDER BY v.w"),
        format!("{BASE} WITH {value} AS v WITH v.w AS v, count(*) AS c ORDER BY v.w"),
        format!("{BASE} WITH {value} AS a ORDER BY a.w"),
    ]
}

#[test]
fn a_sort_key_takes_a_property_only_from_an_entity_a_map_or_null() {
    with_two_pairs("sort-kinds-read", |db| {
        for (value, allowed) in KINDS {
            let mut queries: Vec<String> = sorted_withs(value)
                .iter()
                .map(|with| format!("{with} RETURN 1"))
                .collect();
            for tail in [
                "RETURN v ORDER BY v.w",
                "RETURN DISTINCT v ORDER BY v.w",
                "RETURN v, count(*) AS c ORDER BY v.w",
                "RETURN v.w AS y ORDER BY v.w",
                "RETURN v.w AS v ORDER BY v.w",
                "RETURN v.w AS v, count(*) AS c ORDER BY v.w",
                "RETURN count(v.w) AS c ORDER BY count(v.w)",
            ] {
                queries.push(format!("{BASE} WITH {value} AS v {tail}"));
            }
            queries.push(format!("{BASE} RETURN {value} AS a ORDER BY a.w"));
            for query in queries {
                let res = run_res(db, &query, &HashMap::new());
                if allowed {
                    assert!(res.is_ok(), "{query}: {res:?}");
                } else {
                    assert!(is_type_error(&res), "{query}: {res:?}");
                }
            }
        }
    });
}

#[test]
fn a_sort_key_that_cannot_be_read_stores_nothing() {
    for (value, allowed) in KINDS {
        for with in sorted_withs(value) {
            with_two_pairs("sort-kinds-write", |db| {
                let query = format!("{with} LIMIT 1 CREATE (:P {{k: 100}})");
                let res = run_write_res(db, &query);
                if allowed {
                    assert!(res.is_ok(), "{query}: {res:?}");
                    assert_eq!(nodes(db), 5, "{query}");
                } else {
                    assert!(is_type_error(&res), "{query}: {res:?}");
                    assert_eq!(nodes(db), 4, "{query}");
                }
            });
        }
    }
}

#[test]
fn a_scalar_renamed_onto_a_nodes_name_reaches_no_write() {
    with_two_pairs("sort-renamed-scalar", |db| {
        let res = run_write_res(
            db,
            "MATCH (a:P) WITH a, a.k AS n WITH n AS a, a AS c ORDER BY a.k LIMIT 1 \
             DETACH DELETE c",
        );
        assert!(is_type_error(&res), "{res:?}");
        let res = run_write_res(db, "MATCH (a:P) SET a.hit = 1 RETURN a.k AS a ORDER BY a.w");
        assert!(is_type_error(&res), "{res:?}");
        assert_eq!(nodes(db), 4);
        assert!(run(db, "MATCH (n:P) WHERE n.hit = 1 RETURN n.k")
            .rows
            .is_empty());
    });
}

#[test]
fn a_function_given_the_wrong_type_fails_in_the_sort_key_of_a_write() {
    with_two_pairs("sort-wrong-argument", |db| {
        let res = run_write_res(
            db,
            "MATCH (a:P) WITH a.k AS a ORDER BY id(a) LIMIT 1 CREATE (:P {k: a})",
        );
        assert!(is_type_error(&res), "{res:?}");
        assert_eq!(nodes(db), 4);
        run(db, "MATCH (a:P) RETURN a.k AS a ORDER BY id(a)");
    });
}

#[test]
fn a_map_row_renamed_from_its_item_sorts_by_its_property() {
    with_two_pairs("sort-map-row", |db| {
        let row = |rank: i64| {
            let item = BTreeMap::from([("rank".to_string(), Value::Int(rank))]);
            Value::Map(BTreeMap::from([("item".to_string(), Value::Map(item))]))
        };
        let params = HashMap::from([("rows".to_string(), Value::List(vec![row(2), row(1)]))]);
        let rs = run_res(
            db,
            "UNWIND $rows AS r WITH r.item AS r ORDER BY r.rank RETURN r.rank",
            &params,
        )
        .expect("a map takes a property");
        assert_eq!(int_rows(&rs), vec![vec![1], vec![2]]);
    });
}

#[test]
fn a_variable_named_expr_sorts_by_its_property() {
    with_two_pairs("sort-expr-name", |db| {
        let rs = run(
            db,
            "MATCH (expr:P)-[:R]->(:P) RETURN expr.k AS y, 0 + 0 ORDER BY expr.k DESC",
        );
        assert_eq!(int_rows(&rs), vec![vec![2, 0], vec![1, 0]]);
    });
}

/// Reads of a property from the number `n`, outside any sort key.
const READS_OF_A_NUMBER: [&str; 7] = [
    "WHERE n.w IS NULL CREATE (:P {k: 100})",
    "CREATE (:P {k: 100}) RETURN n.w",
    "CREATE (:P {k: 100}) RETURN DISTINCT n.w",
    "CREATE (:P {k: 100}) RETURN count(n.w)",
    "CREATE (:P {k: 100}) RETURN n.w, count(*)",
    "CREATE (:P {k: 100}) WITH n WHERE n.w IS NULL RETURN n",
    "CREATE (:P {k: 100}) WITH n RETURN n.w",
];

#[test]
fn a_writing_statement_fails_wherever_it_takes_a_property_from_a_number() {
    for tail in READS_OF_A_NUMBER {
        with_two_pairs("read-in-write", |db| {
            let query = format!("MATCH (a:P) WITH a.k AS n {tail}");
            let res = run_write_res(db, &query);
            assert!(is_type_error(&res), "{query}: {res:?}");
            assert_eq!(nodes(db), 4, "{query}");
        });
    }
}

#[test]
fn a_reading_statement_takes_null_from_a_number_outside_sort_keys() {
    with_two_pairs("read-in-read", |db| {
        for tail in [
            "WHERE n.w IS NULL RETURN n.w",
            "RETURN DISTINCT n.w",
            "RETURN count(n.w)",
            "RETURN n.w, count(*)",
            "WITH n WHERE n.w IS NULL RETURN n.w",
            "RETURN n.w AS v ORDER BY v",
        ] {
            let query = format!("MATCH (a:P) WITH a.k AS n {tail}");
            let res = run_res(db, &query, &HashMap::new());
            assert!(res.is_ok(), "{query}: {res:?}");
        }
    });
}

#[test]
fn an_unwind_of_a_property_of_a_number_fails_only_in_a_writing_statement() {
    with_two_pairs("unwind-of-number", |db| {
        let params = HashMap::from([("rows".to_string(), Value::List(vec![Value::Int(1)]))]);
        let unwind = "UNWIND $rows AS r WITH r UNWIND r.key AS y";
        let res = run_res(db, &format!("{unwind} RETURN y"), &params).expect("a read");
        assert!(res.rows.is_empty());
        let res = run_write_with(db, &format!("{unwind} CREATE (:P {{k: y}})"), &params);
        assert!(is_type_error(&res), "{res:?}");
        assert_eq!(nodes(db), 4);
    });
}

#[test]
fn a_looked_up_value_taken_from_a_number_fails_only_in_a_writing_statement() {
    with_two_pairs("seek-of-number", |db| {
        let w = db.begin_write().unwrap();
        let p = w.intern_label("P").unwrap();
        let k = w.intern_propkey("k").unwrap();
        w.commit().unwrap();
        let job = db.create_index(p, k).unwrap();
        while !matches!(
            db.run_index_job_segment(job, 64).unwrap(),
            grax_storage::SegmentOutcome::Completed
        ) {}

        let params = HashMap::from([("rows".to_string(), Value::List(vec![Value::Int(1)]))]);
        for lookup in ["MATCH (n:P {k: r.s})", "MATCH (n:P) WHERE n.k = r.s"] {
            let found = format!("UNWIND $rows AS r {lookup}");
            let res = run_res(db, &format!("{found} RETURN n.k"), &params).expect("a read");
            assert!(res.rows.is_empty());
            let res = run_write_with(db, &format!("{found} DETACH DELETE n"), &params);
            assert!(is_type_error(&res), "{found}: {res:?}");
            assert_eq!(nodes(db), 4);
        }
    });
}

#[test]
fn a_label_test_takes_only_a_node_a_relationship_or_null() {
    with_two_pairs("label-test-kinds", |db| {
        for (value, allowed) in [
            ("a", true),
            ("e", true),
            ("a.nope", true),
            ("a.k", false),
            ("[a.k]", false),
            ("properties(a)", false),
        ] {
            for tail in [
                "RETURN v:P",
                "WHERE v:P RETURN v",
                "RETURN v ORDER BY v:P",
                "WITH v ORDER BY v:P RETURN v",
                "RETURN v:P AS y ORDER BY v:P",
            ] {
                let query = format!("{BASE} WITH {value} AS v {tail}");
                let res = run_res(db, &query, &HashMap::new());
                if allowed {
                    assert!(res.is_ok(), "{query}: {res:?}");
                } else {
                    assert!(is_type_error(&res), "{query}: {res:?}");
                }
            }
        }
    });
}

#[test]
fn a_label_test_on_a_scalar_renamed_onto_a_nodes_name_reaches_no_write() {
    with_two_pairs("label-test-write", |db| {
        let res = run_write_res(
            db,
            "MATCH (a:P) WITH a.k AS a ORDER BY a:P LIMIT 1 CREATE (:P {k: a})",
        );
        assert!(is_type_error(&res), "{res:?}");
        assert_eq!(nodes(db), 4);
    });
}

#[test]
fn a_label_test_on_what_cannot_be_an_entity_is_refused_at_binding() {
    with_two_pairs("label-test-bind", |db| {
        let bind = |src: &str| {
            let parsed = parse_statement(src).expect("parse");
            bind_statement(&parsed, &db.catalog().unwrap())
        };
        for src in [
            "RETURN 1:P",
            "RETURN 'x':P",
            "RETURN [1]:P",
            "MATCH (a:P) WHERE 1:P RETURN a",
            "MATCH (a:P)-[r:R*1..2]->(b:P) RETURN r:P",
            "MATCH (a:P)-[r:R*1..2]->(b:P) WITH r AS s RETURN s:P",
        ] {
            let res = bind(src);
            assert!(
                matches!(res, Err(BindError::LabelTestOnNonEntity { .. })),
                "{src}: {res:?}"
            );
        }
        bind("RETURN null:P").expect("null stays null");
    });
}

#[test]
fn a_returns_alias_takes_its_name_wherever_the_bare_variable_stands() {
    with_two_pairs("sort-alias-and-variable", |db| {
        for items in ["a.k AS a, a", "a, a.k AS a"] {
            let query = format!("MATCH (a:P) RETURN {items} ORDER BY a.w");
            let res = run_res(db, &query, &HashMap::new());
            assert!(is_type_error(&res), "{query}: {res:?}");
        }
    });
}

#[test]
fn the_sort_key_of_a_final_return_fails_only_for_a_property_or_a_label() {
    with_two_pairs("sort-final-return", |db| {
        for key in ["id(n)", "1 / (n - n)", "NOT n"] {
            run_write(
                db,
                &format!("MATCH (a:P) SET a.hit = 1 WITH a.k AS n RETURN n ORDER BY {key}"),
            );
        }
    });
}

#[test]
fn a_bad_sort_key_over_no_rows_is_no_error() {
    with_two_pairs("sort-no-rows", |db| {
        let none = "MATCH (a:P) WHERE a.k = 99 WITH a.k AS n";
        for key in ["n.w", "n:P"] {
            let rs = run(db, &format!("{none} RETURN n ORDER BY {key}"));
            assert!(rs.rows.is_empty());
            run_write(db, &format!("{none} ORDER BY {key} CREATE (:P {{k: n}})"));
        }
        assert_eq!(nodes(db), 4);
    });
}

#[test]
fn a_sort_key_does_not_read_the_rows_an_earlier_where_removed() {
    with_two_pairs("sort-filtered-rows", |db| {
        // `v` is a number on the rows that have `w`, and the node on the others.
        let kept = "MATCH (a:P) WITH coalesce(a.w, a) AS v, a.w AS w WHERE w IS NULL";
        let rs = run(db, &format!("{kept} WITH v ORDER BY v.k RETURN v.k"));
        assert_eq!(int_rows(&rs), vec![vec![10], vec![20]]);
        run_write(
            db,
            &format!("{kept} WITH v ORDER BY v.k LIMIT 1 DETACH DELETE v"),
        );
        let mut left = int_rows(&run(db, "MATCH (n:P) RETURN n.k"));
        left.sort();
        assert_eq!(left, vec![vec![1], vec![2], vec![20]]);
    });
}
