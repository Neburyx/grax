//! Phase 4 slice 15b gate: `SET` + `REMOVE` execution (`plan/4/phase-4-slices.md` slice 15b). Runs
//! end-to-end against a real on-disk `Database` through [`execute_write_and_commit`], like
//! `phase4_write.rs` (slice 15a). `SET`/`REMOVE` reuse 15a's `Eager`-frontier machinery — no new
//! breaker; the coverage here is about the two clauses' own semantics (ADR-069's null-removes-key
//! rule, `=`/`+=` replace-vs-merge, node-or-edge property targets, node-only label targets).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{LabelId, MemoryGovernor, PropKeyId, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write_and_commit, lower_physical, lower_statement,
    parse_statement, push_down_filters, select_seed_and_order, BoundStatement, ExecError,
    ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};

struct Schema {
    person: LabelId,
    name: PropKeyId,
    age: PropKeyId,
}

fn schema(db: &Database) -> Schema {
    let w = db.begin_write().unwrap();
    // KNOWS is interned by the CREATE statements themselves (execution-time interning, ADR).
    let s = Schema {
        person: w.intern_label("Person").unwrap(),
        name: w.intern_propkey("name").unwrap(),
        age: w.intern_propkey("age").unwrap(),
    };
    w.commit().unwrap();
    s
}

fn props(pairs: &[(PropKeyId, Value)]) -> PropMap {
    pairs.iter().cloned().collect()
}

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

fn run_write(db: &Database, src: &str) -> ResultSet {
    run_write_res(db, src).expect("write execution ok")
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

fn int_at(rs: &ResultSet, r: usize, c: usize) -> i64 {
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Int(n)) => *n,
        other => panic!("row {r} col {c}: expected Int, got {other:?}"),
    }
}

fn strings(rs: &ResultSet, c: usize) -> Vec<String> {
    let mut out: Vec<String> = (0..rs.rows.len()).map(|r| str_at(rs, r, c)).collect();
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
// 1. SET / REMOVE a scalar property on a node.
// ============================================================================================

#[test]
fn set_a_node_property() {
    with_db("set-node-prop", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();

        run_write(db, "MATCH (a:Person) SET a.age = 30");
        let rs = run(db, "MATCH (a:Person) RETURN a.age");
        assert_eq!(int_at(&rs, 0, 0), 30);
    });
}

#[test]
fn set_reads_its_own_write_in_the_same_statement() {
    with_db("set-read-own-write", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();

        let rs = run_write(db, "MATCH (a:Person) SET a.age = 30 RETURN a.age");
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(int_at(&rs, 0, 0), 30);
    });
}

#[test]
fn set_property_to_null_removes_it_adr_069() {
    with_db("set-null-removes", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("A".into())), (s.age, Value::Int(30))]),
        )
        .unwrap();
        w.commit().unwrap();

        // `SET a.age = null` must REMOVE the key (ADR-069: PropMap never stores a literal null).
        run_write(db, "MATCH (a:Person) SET a.age = null");
        let rs = run(db, "MATCH (a:Person) WHERE a.age IS NULL RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A".to_string()]);
    });
}

#[test]
fn remove_a_node_property() {
    with_db("remove-node-prop", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("A".into())), (s.age, Value::Int(30))]),
        )
        .unwrap();
        w.commit().unwrap();

        run_write(db, "MATCH (a:Person) REMOVE a.age");
        let rs = run(db, "MATCH (a:Person) WHERE a.age IS NULL RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A".to_string()]);
    });
}

// ============================================================================================
// 2. SET / REMOVE a label.
// ============================================================================================

#[test]
fn set_and_remove_a_label() {
    with_db("set-remove-label", |db, s| {
        let w = db.begin_write().unwrap();
        let vip = w.intern_label("VIP").unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();
        let _ = vip;

        run_write(db, "MATCH (a:Person) SET a:VIP");
        let rs = run(db, "MATCH (a:Person:VIP) RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A".to_string()]);

        run_write(db, "MATCH (a:Person) REMOVE a:VIP");
        let rs2 = run(db, "MATCH (a:Person:VIP) RETURN a.name");
        assert_eq!(rs2.rows.len(), 0, "VIP label must be gone");
    });
}

#[test]
fn setting_a_label_on_an_already_labeled_node_is_idempotent() {
    with_db("set-label-idempotent", |db, s| {
        run_write(db, "CREATE (a:Person {name: 'A'})");
        run_write(db, "MATCH (a:Person) SET a:Person");
        let rs = run(db, "MATCH (a:Person) RETURN a.name");
        assert_eq!(rs.rows.len(), 1, "must not duplicate the label / the node");
        let _ = s;
    });
}

#[test]
fn set_label_on_a_relationship_slot_is_slot_not_node() {
    with_db("set-label-on-edge", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        let err = run_write_res(db, "MATCH (a)-[r:KNOWS]->(b) SET r:VIP").unwrap_err();
        assert!(
            matches!(err, ExecError::Traverse(TraverseError::SlotNotNode(_))),
            "expected SlotNotNode, got {err:?}"
        );
    });
}

// ============================================================================================
// 3. SET / REMOVE on a relationship (edge) property — real Cypher allows this exactly like a node.
// ============================================================================================

#[test]
fn set_and_remove_a_relationship_property() {
    with_db("set-edge-prop", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        run_write(db, "MATCH (a)-[r:KNOWS]->(b) SET r.since = 2020");
        let rs = run(
            db,
            "MATCH (a)-[r:KNOWS]->(b) WHERE r.since = 2020 RETURN a.name",
        );
        assert_eq!(strings(&rs, 0), vec!["A".to_string()]);

        run_write(db, "MATCH (a)-[r:KNOWS]->(b) REMOVE r.since");
        let rs2 = run(
            db,
            "MATCH (a)-[r:KNOWS]->(b) WHERE r.since IS NULL RETURN a.name",
        );
        assert_eq!(strings(&rs2, 0), vec!["A".to_string()]);
    });
}

// ============================================================================================
// 4. Whole-property `=` (replace) vs `+=` (merge), ADR-069's ambient null-removes-key rule.
// ============================================================================================

#[test]
fn replace_properties_clears_keys_not_in_the_map() {
    with_db("replace-props", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("A".into())), (s.age, Value::Int(30))]),
        )
        .unwrap();
        w.commit().unwrap();

        // `age` is NOT in the replacement map, so it must be cleared entirely (full replace).
        run_write(db, "MATCH (a:Person) SET a = {name: 'A2'}");
        let rs = run(
            db,
            "MATCH (a:Person) RETURN a.name, a.age IS NULL AS age_null",
        );
        assert_eq!(str_at(&rs, 0, 0), "A2");
        match &rs.rows[0][1] {
            ResultCell::Value(Value::Bool(b)) => assert!(*b, "age must be cleared by the replace"),
            other => panic!("expected Bool, got {other:?}"),
        }
    });
}

#[test]
fn replace_properties_with_a_null_entry_leaves_that_key_absent() {
    with_db("replace-props-null-entry", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("A".into())), (s.age, Value::Int(30))]),
        )
        .unwrap();
        w.commit().unwrap();

        // ADR-069: `SET n = {name: 'A2', age: null}` sets `name` and leaves `age` absent.
        run_write(db, "MATCH (a:Person) SET a = {name: 'A2', age: null}");
        let rs = run(db, "MATCH (a:Person) WHERE a.age IS NULL RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A2".to_string()]);
    });
}

#[test]
fn merge_properties_keeps_untouched_keys() {
    with_db("merge-props", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("A".into())), (s.age, Value::Int(30))]),
        )
        .unwrap();
        w.commit().unwrap();

        // `+=` only touches the keys it mentions -- `name` is untouched, `age` is updated.
        run_write(db, "MATCH (a:Person) SET a += {age: 31}");
        let rs = run(db, "MATCH (a:Person) RETURN a.name, a.age");
        assert_eq!(str_at(&rs, 0, 0), "A");
        assert_eq!(int_at(&rs, 0, 1), 31);
    });
}

#[test]
fn merge_properties_with_a_null_entry_removes_that_key() {
    with_db("merge-props-null", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(
            vec![s.person],
            props(&[(s.name, Value::Str("A".into())), (s.age, Value::Int(30))]),
        )
        .unwrap();
        w.commit().unwrap();

        run_write(db, "MATCH (a:Person) SET a += {age: null}");
        let rs = run(db, "MATCH (a:Person) WHERE a.age IS NULL RETURN a.name");
        assert_eq!(strings(&rs, 0), vec!["A".to_string()]);
    });
}

// ============================================================================================
// 5. Multi-row correctness + LIMIT/SKIP regression guard (same class as slice 15a's B1 fix,
//    proactively covered here since SetProp/Remove use the identical double-Eager wrap).
// ============================================================================================

#[test]
fn set_over_multiple_rows_uses_each_rows_own_value() {
    with_db("set-multi-row", |db, s| {
        let w = db.begin_write().unwrap();
        for name in ["A", "B", "C"] {
            w.create_node(vec![s.person], props(&[(s.name, Value::Str(name.into()))]))
                .unwrap();
        }
        w.commit().unwrap();

        // Each row's SET must use THAT row's own bound `a.name`, not a shared/stale value.
        run_write(db, "MATCH (a:Person) SET a.name = a.name + '_tag'");
        let rs = run(db, "MATCH (a:Person) RETURN a.name");
        assert_eq!(
            strings(&rs, 0),
            vec![
                "A_tag".to_string(),
                "B_tag".to_string(),
                "C_tag".to_string()
            ]
        );
    });
}

#[test]
fn set_with_limit_still_updates_every_matched_row() {
    with_db("set-limit", |db, s| {
        let w = db.begin_write().unwrap();
        for name in ["A", "B", "C"] {
            w.create_node(vec![s.person], props(&[(s.name, Value::Str(name.into()))]))
                .unwrap();
        }
        w.commit().unwrap();

        let rs = run_write(db, "MATCH (a:Person) SET a.age = 1 RETURN a LIMIT 1");
        assert_eq!(rs.rows.len(), 1, "LIMIT still shapes the RETURN to 1 row");

        let updated = run(db, "MATCH (a:Person) WHERE a.age = 1 RETURN a.name");
        assert_eq!(
            updated.rows.len(),
            3,
            "all 3 matched rows must have been updated, regardless of RETURN's LIMIT 1"
        );
    });
}

#[test]
fn remove_with_skip_still_updates_every_matched_row() {
    with_db("remove-skip", |db, s| {
        let w = db.begin_write().unwrap();
        for name in ["A", "B", "C"] {
            w.create_node(
                vec![s.person],
                props(&[(s.name, Value::Str(name.into())), (s.age, Value::Int(1))]),
            )
            .unwrap();
        }
        w.commit().unwrap();

        let rs = run_write(db, "MATCH (a:Person) REMOVE a.age RETURN a SKIP 2");
        assert_eq!(rs.rows.len(), 1);

        let remaining = run(db, "MATCH (a:Person) WHERE a.age IS NOT NULL RETURN a.name");
        assert_eq!(
            remaining.rows.len(),
            0,
            "all 3 matched rows must have had age removed, regardless of SKIP"
        );
    });
}

#[test]
fn remove_with_limit_still_updates_every_matched_row() {
    // Regression coverage gap the review named: `SKIP` alone (no `LIMIT`) never truncates the pull
    // chain (the `Skip` operator must fully drain its child to know what to discard), so the
    // `remove_with_skip_...` test above would still pass even without `Remove`'s output-side
    // `Eager` breaker. Only `LIMIT` actually exercises the truncation bug class (mirrors
    // `set_with_limit_still_updates_every_matched_row`); the review independently proved this via a
    // throwaway test (`left: 2, right: 0` without the fix) before this was folded in permanently.
    with_db("remove-limit", |db, s| {
        let w = db.begin_write().unwrap();
        for name in ["A", "B", "C"] {
            w.create_node(
                vec![s.person],
                props(&[(s.name, Value::Str(name.into())), (s.age, Value::Int(1))]),
            )
            .unwrap();
        }
        w.commit().unwrap();

        let rs = run_write(db, "MATCH (a:Person) REMOVE a.age RETURN a LIMIT 1");
        assert_eq!(rs.rows.len(), 1, "LIMIT still shapes the RETURN to 1 row");

        let remaining = run(db, "MATCH (a:Person) WHERE a.age IS NOT NULL RETURN a.name");
        assert_eq!(
            remaining.rows.len(),
            0,
            "all 3 matched rows must have had age removed, regardless of RETURN's LIMIT 1"
        );
    });
}

// ============================================================================================
// 6. Robustness: a property target that is neither a node nor an edge; a label target that is
//    not a node. Both SET and REMOVE variants (the review found the suite only covered these for
//    SET, not REMOVE, even though the underlying Remove code path is the same shape).
// ============================================================================================

#[test]
fn set_property_on_a_non_entity_slot_errors_cleanly() {
    with_db("set-non-entity", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();

        // `n` is bound to a scalar (a.name), not an entity -- SET on it must error, never panic or
        // silently no-op.
        let err = run_write_res(db, "MATCH (a:Person) WITH a.name AS n SET n.x = 1").unwrap_err();
        assert!(
            matches!(err, ExecError::Traverse(TraverseError::SlotNotEntity(_))),
            "expected SlotNotEntity, got {err:?}"
        );
    });
}

#[test]
fn remove_property_on_a_non_entity_slot_errors_cleanly() {
    with_db("remove-non-entity", |db, s| {
        let w = db.begin_write().unwrap();
        w.create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
            .unwrap();
        w.commit().unwrap();

        let err = run_write_res(db, "MATCH (a:Person) WITH a.name AS n REMOVE n.x").unwrap_err();
        assert!(
            matches!(err, ExecError::Traverse(TraverseError::SlotNotEntity(_))),
            "expected SlotNotEntity, got {err:?}"
        );
    });
}

#[test]
fn remove_label_on_a_relationship_slot_is_slot_not_node() {
    with_db("remove-label-on-edge", |db, _s| {
        run_write(
            db,
            "CREATE (a:Person {name: 'A'})-[:KNOWS]->(b:Person {name: 'B'})",
        );
        let err = run_write_res(db, "MATCH (a)-[r:KNOWS]->(b) REMOVE r:VIP").unwrap_err();
        assert!(
            matches!(err, ExecError::Traverse(TraverseError::SlotNotNode(_))),
            "expected SlotNotNode, got {err:?}"
        );
    });
}
