//! Core-P6B Slice 2, sub-slice 2a gate: pins the already-shipped fresh-slot semantics of an
//! unbound `CREATE` node variable as a durable regression, per ADR-082's fresh-node provenance
//! classification. No production behavior changes here -- this file is the regression oracle for
//! `plan/mvp/STATUS.md`'s reproduced hazard
//! (`MATCH (a:Person {key:1}) CREATE (a)-[:KNOWS]->(b:Person {key:2})`), which succeeds, creates one
//! new node, and leaves two nodes matching `key:2`. This crate keeps no shared test-support module
//! across its phase6* files (established per-file convention; see `phase6d_slice1.rs`'s own doc
//! comment), so every helper below is this file's own copy.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, NodeId, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write_and_commit, lower_physical, lower_statement,
    parse_statement, push_down_filters, select_seed_and_order, BindError, BoundParsedStatement,
    BoundStatement, ExecError, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.intern_reltype("KNOWS").unwrap();
    w.intern_reltype("SEED").unwrap();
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

fn run(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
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
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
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

/// Plans and executes `src` as a **write** statement against a fresh `WriteTxn`, committing only on
/// success -- `execute_write_and_commit` owns the whole commit/rollback lifecycle.
fn run_write_and_commit(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = w.catalog();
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

fn node_id_at(rs: &ResultSet, row: usize, col: usize) -> NodeId {
    match &rs.rows[row][col] {
        ResultCell::Node(n) => n.id,
        other => panic!("row {row} col {col}: expected Node, got {other:?}"),
    }
}

fn edge_dst_at(rs: &ResultSet, row: usize, col: usize) -> NodeId {
    match &rs.rows[row][col] {
        ResultCell::Edge(e) => e.dst,
        other => panic!("row {row} col {col}: expected Edge, got {other:?}"),
    }
}

fn int_at(rs: &ResultSet, row: usize, col: usize) -> i64 {
    match &rs.rows[row][col] {
        ResultCell::Value(Value::Int(n)) => *n,
        other => panic!("row {row} col {col}: expected Int, got {other:?}"),
    }
}

fn count_persons_with_key(db: &Database, key: i64) -> i64 {
    let rs = run(
        db,
        &format!("MATCH (n:Person {{key: {key}}}) RETURN count(*) AS c"),
    )
    .expect("count query must execute");
    int_at(&rs, 0, 0)
}

/// The exact positive-case and durability facts this test pins, re-asserted verbatim against
/// whichever live `Database` handle the caller supplies (pre-reopen or post-reopen) -- so the
/// durability re-check in step 2 cannot silently diverge from step 1's own assertions.
fn assert_positive_case_facts(db: &Database, fresh_b: NodeId, preexisting_key2: NodeId) {
    assert_eq!(
        db.node_count().unwrap(),
        3,
        "exactly one new Person node beyond the two seeded ones"
    );
    assert_eq!(
        db.edge_count().unwrap(),
        1,
        "exactly one relationship must exist anywhere in the database"
    );
    assert_eq!(
        count_persons_with_key(db, 2),
        2,
        "both the pre-existing and the newly created node must match key:2"
    );
    let reread = run(
        db,
        "MATCH (x:Person {key: 1})-[e:KNOWS]->(y:Person {key: 2}) RETURN e",
    )
    .expect("read back the committed relationship");
    assert_eq!(
        reread.rows.len(),
        1,
        "exactly one KNOWS relationship must exist between this pair"
    );
    let dst = edge_dst_at(&reread, 0, 0);
    assert_eq!(
        dst, fresh_b,
        "the relationship must target the freshly created node, never the pre-existing key:2 node"
    );
    assert_ne!(
        fresh_b, preexisting_key2,
        "the CREATE-introduced node must be a distinct identity from the pre-existing key:2 node"
    );
}

mod phase6b_gate {
    use super::*;

    /// Core-P6B-R04 / slice acceptance criterion C1: the reproduced ambiguous-`CREATE` hazard
    /// (`plan/mvp/STATUS.md` line 55) continues to create a fresh node under the pinned semantics,
    /// that fact survives a real close/reopen, and an already-bound control reuses the existing
    /// node instead of duplicating it. No assertion anywhere accepts statement rejection or a
    /// match-or-create/`MERGE`-shaped result as an alternative outcome for either case.
    #[test]
    fn unbound_create_semantics() {
        // Step 1: seed and run the positive case (the exact authority hazard statement).
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("positive").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        schema(db);
        run_write_and_commit(db, "CREATE (:Person {key: 1})").expect("seed key:1");
        run_write_and_commit(db, "CREATE (:Person {key: 2})").expect("seed key:2");

        let preexisting = run(db, "MATCH (n:Person {key: 2}) RETURN n").expect("read seeded key:2");
        assert_eq!(preexisting.rows.len(), 1, "exactly one seeded key:2 node");
        let preexisting_key2 = node_id_at(&preexisting, 0, 0);

        assert_eq!(
            db.node_count().unwrap(),
            2,
            "two seeded nodes before the hazard statement"
        );
        assert_eq!(
            db.edge_count().unwrap(),
            0,
            "no relationship exists before the hazard statement"
        );

        let hazard = run_write_and_commit(
            db,
            "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2}) RETURN a, b",
        )
        .expect("the pinned hazard statement must succeed, never be rejected");
        assert_eq!(hazard.rows.len(), 1, "exactly one pairing row");
        let fresh_b = node_id_at(&hazard, 0, 1);

        assert_positive_case_facts(db, fresh_b, preexisting_key2);

        // Step 2: durability -- close and reopen, then re-assert every positive-case fact.
        drop(hazard);
        drop(preexisting);
        drop(borrowed);
        drop(owned);
        let reopened =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened_borrowed = reopened.borrow();
        assert_positive_case_facts(reopened_borrowed.handle(), fresh_b, preexisting_key2);
        drop(reopened_borrowed);
        reopened.close().unwrap();

        // Step 3: negative control, in a second fresh database -- `b` is bound before the
        // `CREATE` through an ordinary connected pattern (pre-Core-P6B capability; no dependency
        // on Slice 1's independent-anchor `CREATE`), so it must reuse the existing node rather
        // than duplicate it.
        let authority2 = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("negative-control").unwrap(),
        );
        let owned2 =
            OwnedTemporaryDatabase::create(&authority2, |path| Database::create(path)).unwrap();
        let borrowed2 = owned2.borrow();
        let db2 = borrowed2.handle();
        schema(db2);
        run_write_and_commit(db2, "CREATE (:Person {key: 1})-[:SEED]->(:Person {key: 2})")
            .expect("seed the connected control pair");

        let preexisting2 =
            run(db2, "MATCH (n:Person {key: 2}) RETURN n").expect("read seeded control key:2");
        assert_eq!(
            preexisting2.rows.len(),
            1,
            "exactly one seeded control key:2 node"
        );
        let preexisting_control_key2 = node_id_at(&preexisting2, 0, 0);
        assert_eq!(
            db2.edge_count().unwrap(),
            1,
            "only the seeded SEED edge exists before the control statement"
        );

        run_write_and_commit(
            db2,
            "MATCH (a:Person {key: 1})-[:SEED]->(b:Person {key: 2}) CREATE (a)-[:KNOWS]->(b) \
             RETURN a, b",
        )
        .expect("the already-bound control must succeed, never be rejected");

        // `RETURN b` alone would prove nothing here: `b` is a variable already bound by `MATCH`
        // before `CREATE` runs, so its echoed identity is unaffected by whether `CREATE` actually
        // created anything. Read back the real `KNOWS` edge instead.
        let control_edge = run(
            db2,
            "MATCH (x:Person {key: 1})-[e:KNOWS]->(y:Person {key: 2}) RETURN e",
        )
        .expect("read back the control's committed relationship");
        assert_eq!(
            control_edge.rows.len(),
            1,
            "exactly one KNOWS relationship must exist between this pair"
        );
        let control_dst = edge_dst_at(&control_edge, 0, 0);

        assert_eq!(
            control_dst, preexisting_control_key2,
            "an already-bound endpoint must be reused, never duplicated into a fresh node"
        );
        assert_eq!(
            db2.node_count().unwrap(),
            2,
            "the already-bound control must create no new node"
        );
        assert_eq!(
            count_persons_with_key(db2, 2),
            1,
            "the already-bound control must not create a second key:2 match"
        );
        assert_eq!(
            db2.edge_count().unwrap(),
            2,
            "the pre-existing SEED edge plus exactly one new KNOWS edge must exist"
        );

        drop(control_edge);
        drop(preexisting2);
        drop(borrowed2);
        owned2.close().unwrap();
    }
}
