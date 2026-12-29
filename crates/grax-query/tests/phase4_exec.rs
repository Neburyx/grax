//! Phase 4 slice 13 gate: the expression evaluator + read-executor spine.
//! Unlike the earlier phase-4 gates (which bind against a
//! `FakeStorage` catalog), these run the **whole** pipeline end-to-end against one real on-disk
//! `Database` — binding **and** executing against the same `db.catalog()`, so interned label/
//! rel-type/prop-key ids are consistent between plan time and de-intern (result) time.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{
    Direction as TopoDirection, EdgeId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap,
    RelTypeId, ResultCell, Value,
};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    render_plan, select_seed_and_order, BoundStatement, EdgeOrder, ExecError, PhysicalCloseTarget,
    PhysicalOp, PhysicalParsedStatement, PhysicalPlan, PhysicalStatement, PhysicalVarTarget,
    PlanNode, ResultSet, Slot,
};
use grax_storage::{CatalogRow, Database, IndexState, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

/// Interned schema ids for a freshly-created database (interned by name so `db.catalog()` resolves
/// them at both plan and result time).
struct Schema {
    person: LabelId,
    company: LabelId,
    knows: RelTypeId,
    works_at: RelTypeId,
    name: PropKeyId,
    age: PropKeyId,
    /// Interned so a variable-length relationship's per-hop property filter (`{since: 2020}`) and
    /// `WHERE p.since > ...` both resolve a real key instead of tripping
    /// `PatternGraphPlan::has_unknown_name` (which would silently degrade the plan to an
    /// `EmptyScan`, hiding the per-hop-filter rejection this file's tests need to observe).
    since: PropKeyId,
}

fn schema(db: &Database) -> Schema {
    let w = db.begin_write().unwrap();
    let s = Schema {
        person: w.intern_label("Person").unwrap(),
        company: w.intern_label("Company").unwrap(),
        knows: w.intern_reltype("KNOWS").unwrap(),
        works_at: w.intern_reltype("WORKS_AT").unwrap(),
        name: w.intern_propkey("name").unwrap(),
        age: w.intern_propkey("age").unwrap(),
        since: w.intern_propkey("since").unwrap(),
    };
    w.commit().unwrap();
    s
}

fn props(pairs: &[(PropKeyId, Value)]) -> PropMap {
    pairs.iter().cloned().collect()
}

fn run_with(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    caps: Caps,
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
        caps,
    )
}

fn run(db: &Database, src: &str) -> ResultSet {
    run_with(db, src, &HashMap::new(), Caps::default()).expect("execution ok")
}

/// A single scalar value out of `rows[r][c]`.
fn scalar(rs: &ResultSet, r: usize, c: usize) -> &Value {
    match &rs.rows[r][c] {
        ResultCell::Value(v) => v,
        other => panic!("expected a scalar at [{r}][{c}], got {other:?}"),
    }
}

fn node_id(rs: &ResultSet, r: usize, c: usize) -> NodeId {
    match &rs.rows[r][c] {
        ResultCell::Node(n) => n.id,
        other => panic!("expected a node at [{r}][{c}], got {other:?}"),
    }
}

/// Sorted `i64`s from column `c` (row order is unspecified without ORDER BY, so tests sort).
fn ints(rs: &ResultSet, c: usize) -> Vec<i64> {
    let mut out: Vec<i64> = rs
        .rows
        .iter()
        .map(|row| match &row[c] {
            ResultCell::Value(Value::Int(i)) => *i,
            other => panic!("expected Int, got {other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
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

#[test]
fn clauses_match_where_return_projects_properties() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("match-where-return").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    w.create_node(
        vec![s.person],
        props(&[(s.name, Value::Str("Ada".into())), (s.age, Value::Int(40))]),
    )
    .unwrap();
    w.create_node(
        vec![s.person],
        props(&[(s.name, Value::Str("Bo".into())), (s.age, Value::Int(20))]),
    )
    .unwrap();
    w.create_node(
        vec![s.person],
        props(&[(s.name, Value::Str("Cy".into())), (s.age, Value::Int(35))]),
    )
    .unwrap();
    w.commit().unwrap();

    // WHERE filters to ages > 30 → {Ada 40, Cy 35}; RETURN projects name (a computed property).
    let rs = run(db, "MATCH (a:Person) WHERE a.age > 30 RETURN a.name");
    assert_eq!(rs.columns, vec!["a.name".to_string()]);
    assert_eq!(strings(&rs, 0), vec!["Ada".to_string(), "Cy".to_string()]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn clauses_return_bare_entity_hydrates_labels_and_props() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("return-entity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let ada = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("Ada".into()))]))
        .unwrap();
    w.commit().unwrap();

    let rs = run(db, "MATCH (a:Person) RETURN a");
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(node_id(&rs, 0, 0), ada);
    match &rs.rows[0][0] {
        ResultCell::Node(n) => {
            assert!(
                n.labels.contains(&s.person),
                "hydrated node carries its label"
            );
            match n.props.get(&s.name) {
                Some(Value::Str(x)) => assert_eq!(x, "Ada"),
                other => panic!("expected name=Ada, got {other:?}"),
            }
        }
        other => panic!("expected a node, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn clauses_two_hop_expand_returns_neighbor_property() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("two-hop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(a, c, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    // From A, the two KNOWS neighbors are B and C.
    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS]->(b:Person) RETURN b.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string(), "C".to_string()]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn rel_property_residual_filters_on_the_edge() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rel-residual").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let since = {
        let w = db.begin_write().unwrap();
        let id = w.intern_propkey("since").unwrap();
        w.commit().unwrap();
        id
    };
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, props(&[(since, Value::Int(2020))]))
        .unwrap();
    w.create_edge(a, c, s.knows, props(&[(since, Value::Int(2010))]))
        .unwrap();
    w.commit().unwrap();

    // Inline relationship-property filter `{since: 2020}` is an ADR-059 residual on the expand →
    // only the A→B edge qualifies, so only B is returned.
    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS {since: 2020}]->(b) RETURN b.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string()]);

    // Same via a WHERE on the relationship variable.
    let rs2 = run(
        db,
        "MATCH (a:Person {name: 'A'})-[r:KNOWS]->(b) WHERE r.since >= 2015 RETURN b.name",
    );
    assert_eq!(strings(&rs2, 0), vec!["B".to_string()]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn relationship_uniqueness_holds_end_to_end() {
    // One undirected-usable edge a—b. A 2-hop `Both` walk from a must not return to a by reusing
    // that same edge (ADR-040: a clause uses a relationship once), so the pattern yields no rows.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("uniqueness").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS]-(b)-[:KNOWS]-(c) RETURN c.name",
    );
    assert!(
        rs.rows.is_empty(),
        "must not walk a—b—a by reusing the single edge; got {:?}",
        rs.rows
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn query_resource_limits_trips_max_rows() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("resource-limits").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    for _ in 0..5 {
        w.create_node(vec![s.person], PropMap::new()).unwrap();
    }
    w.commit().unwrap();

    // Five matching nodes, cap at 2 rows → producing the 3rd row errors with a resource cap.
    let caps = Caps {
        max_rows: 2,
        max_unwind_list_len: u64::MAX,
        max_path_len: 64,
    };
    let err = run_with(db, "MATCH (a:Person) RETURN a", &HashMap::new(), caps).unwrap_err();
    assert!(
        matches!(
            err,
            ExecError::Traverse(grax_traverse::TraverseError::Cap("max_rows"))
        ),
        "expected a max_rows cap error, got {err:?}"
    );

    // The same query without the cap succeeds and returns all five.
    let rs = run(db, "MATCH (a:Person) RETURN a");
    assert_eq!(rs.rows.len(), 5);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn three_valued_where_drops_null_comparisons() {
    // A node without an `age` property: `a.age > 30` is NULL (missing ≡ null), which is not TRUE,
    // so the row is dropped — it neither passes nor errors.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("three-valued").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    w.create_node(
        vec![s.person],
        props(&[
            (s.name, Value::Str("HasAge".into())),
            (s.age, Value::Int(40)),
        ]),
    )
    .unwrap();
    w.create_node(
        vec![s.person],
        props(&[(s.name, Value::Str("NoAge".into()))]),
    )
    .unwrap();
    w.commit().unwrap();

    let rs = run(db, "MATCH (a:Person) WHERE a.age > 30 RETURN a.name");
    assert_eq!(strings(&rs, 0), vec!["HasAge".to_string()]);

    // IS NULL surfaces the missing-property node explicitly.
    let rs2 = run(db, "MATCH (a:Person) WHERE a.age IS NULL RETURN a.name");
    assert_eq!(strings(&rs2, 0), vec!["NoAge".to_string()]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn entity_accessor_functions_deintern_names() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("functions").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w.create_node(vec![s.company], PropMap::new()).unwrap();
    w.create_edge(a, b, s.works_at, PropMap::new()).unwrap();
    w.commit().unwrap();

    // labels(a) de-interns LabelId → "Person"; type(r) de-interns RelTypeId → "WORKS_AT".
    let rs = run(
        db,
        "MATCH (a:Person)-[r:WORKS_AT]->(c) RETURN labels(a), type(r), id(a)",
    );
    assert_eq!(rs.rows.len(), 1);
    match scalar(&rs, 0, 0) {
        Value::List(ls) => match ls.as_slice() {
            [Value::Str(s)] => assert_eq!(s, "Person"),
            other => panic!("expected [\"Person\"], got {other:?}"),
        },
        other => panic!("expected a label list, got {other:?}"),
    }
    match scalar(&rs, 0, 1) {
        Value::Str(s) => assert_eq!(s, "WORKS_AT"),
        other => panic!("expected WORKS_AT, got {other:?}"),
    }
    match scalar(&rs, 0, 2) {
        Value::Int(i) => assert_eq!(*i, a.get() as i64),
        other => panic!("expected an int id, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn clauses_skip_and_limit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("skip-limit").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    for i in 0..5 {
        w.create_node(vec![s.person], props(&[(s.age, Value::Int(i))]))
            .unwrap();
    }
    w.commit().unwrap();

    // 5 nodes; SKIP 1 LIMIT 2 yields exactly 2 rows (which specific rows is unspecified without
    // ORDER BY, so assert only the count — set membership is covered elsewhere).
    let rs = run(db, "MATCH (a:Person) RETURN a.age SKIP 1 LIMIT 2");
    assert_eq!(rs.rows.len(), 2);

    let rs_all = run(db, "MATCH (a:Person) RETURN a.age");
    assert_eq!(ints(&rs_all, 0), vec![0, 1, 2, 3, 4]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn with_chaining_expands_off_a_carried_variable() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("with-chain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(
            vec![s.company],
            props(&[(s.name, Value::Str("Acme".into()))]),
        )
        .unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(a, c, s.works_at, PropMap::new()).unwrap();
    w.commit().unwrap();

    // Segment 1 seeds `a`; segment 2 expands a KNOWS neighbor off the carried `a`.
    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'}) WITH a MATCH (a)-[:KNOWS]->(b) RETURN b.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string()]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn relationship_uniqueness_resets_across_a_with_boundary() {
    // Regression for the slice-13 review blocker: uniqueness is per-segment and resets across WITH.
    // Graph: a-[:KNOWS]->b, a-[:KNOWS]->c. Segment 1 binds an edge (a->x); segment 2 re-traverses
    // a's KNOWS edges independently. Correct Cypher: segment 1 yields x∈{b,c} (2 rows), and for each
    // segment 2's y ranges over ALL of a's neighbors {b,c} → 4 rows total ({B,B,C,C} as a multiset).
    // (Before the fix, the shared used-edge trail leaked segment 1's edge into segment 2, wrongly
    // dropping the re-traversed neighbor → only 2 rows.)
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("uniqueness-with-reset").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(a, c, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS]->(x) WITH a MATCH (a)-[:KNOWS]->(y) RETURN y.name",
    );
    assert_eq!(
        strings(&rs, 0),
        vec![
            "B".to_string(),
            "B".to_string(),
            "C".to_string(),
            "C".to_string()
        ],
        "segment 2 must re-traverse both edges independently of segment 1's bound edge"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn an_index_entry_is_believed_and_a_scan_reads_the_record() {
    // A wrong index entry (value "Ada" pointing at a node actually named "Zoe"). The entry answers
    // the predicate it was sought by, so the record is not read to test it again: the database is
    // damaged, and the seek reports what the index says, as a label scan reports what the label
    // index says.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("index-stale").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let zoe = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("Zoe".into()))]))
        .unwrap();
    w.commit().unwrap();

    // Register an online :Person(name) index but insert a WRONG entry: "Ada" → zoe.
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(s.person, s.name, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    let enc = grax_storage::order_key::encode(&Value::Str("Ada".into())).unwrap();
    w.prop_index_insert(index_id, generation, &enc, zoe)
        .unwrap();
    w.commit().unwrap();

    let rs = run(db, "MATCH (a:Person {name: 'Ada'}) RETURN a");
    assert_eq!(rs.rows.len(), 1, "the entry is believed; got {:?}", rs.rows);
    // A filter the entry does not answer still reads the record.
    let rs = run(
        db,
        "MATCH (a:Person {name: 'Ada'}) WHERE a.name ENDS WITH 'da' RETURN a",
    );
    assert!(rs.rows.is_empty(), "got {:?}", rs.rows);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn parameters_substitute_and_unknown_errors() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("params").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    w.create_node(vec![s.person], props(&[(s.name, Value::Str("Ada".into()))]))
        .unwrap();
    w.create_node(vec![s.person], props(&[(s.name, Value::Str("Bo".into()))]))
        .unwrap();
    w.commit().unwrap();

    let mut params = HashMap::new();
    params.insert("who".to_string(), Value::Str("Ada".into()));
    let rs = run_with(
        db,
        "MATCH (a:Person) WHERE a.name = $who RETURN a.name",
        &params,
        Caps::default(),
    )
    .unwrap();
    assert_eq!(strings(&rs, 0), vec!["Ada".to_string()]);

    // A referenced parameter with no binding is a clear error (binder defers this to execution).
    let err = run_with(
        db,
        "MATCH (a:Person) WHERE a.name = $missing RETURN a.name",
        &HashMap::new(),
        Caps::default(),
    )
    .unwrap_err();
    assert!(
        matches!(err, ExecError::UnknownParameter(ref n) if n == "missing"),
        "got {err:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn index_seek_path_returns_the_same_answer_as_a_scan() {
    // With an online index on :Person(name), the planner picks an IndexSeekScan, which must return
    // exactly the matching node — identical to a label scan.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("index-seek").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let ada = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("Ada".into()))]))
        .unwrap();
    let _bo = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("Bo".into()))]))
        .unwrap();
    w.commit().unwrap();

    // Register an online index over :Person(name) and populate its one matching entry.
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(s.person, s.name, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    let enc = grax_storage::order_key::encode(&Value::Str("Ada".into())).unwrap();
    w.prop_index_insert(index_id, generation, &enc, ada)
        .unwrap();
    w.commit().unwrap();

    let rs = run(db, "MATCH (a:Person {name: 'Ada'}) RETURN a");
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(node_id(&rs, 0, 0), ada);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn cyclic_pattern_closes_via_expand_into() {
    // A triangle a→b→c→a returns the closed triples; the back-edge is an ExpandInto (slice 11),
    // executed here via edges_between.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cyclic").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(b, c, s.knows, PropMap::new()).unwrap();
    w.create_edge(c, a, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    let rs = run(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a) RETURN a.name, b.name, c.name",
    );
    // Three rotations of the same directed triangle (a,b,c), (b,c,a), (c,a,b).
    assert_eq!(rs.rows.len(), 3, "got {:?}", rs.rows);
    for row in &rs.rows {
        let names: Vec<String> = row
            .iter()
            .map(|c| match c {
                ResultCell::Value(Value::Str(x)) => x.clone(),
                other => panic!("expected str, got {other:?}"),
            })
            .collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(
            sorted,
            vec!["A".to_string(), "B".to_string(), "C".to_string()]
        );
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn var_length_expand_reaches_multi_hop_neighbors() {
    // A path a→b→c; `(a)-[:KNOWS*1..2]->(x)` reaches b (1 hop) and c (2 hops).
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("varlen").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(b, c, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    let rs = run(
        db,
        "MATCH (a:Person {name: 'A'})-[:KNOWS*1..2]->(x) RETURN x.name",
    );
    assert_eq!(strings(&rs, 0), vec!["B".to_string(), "C".to_string()]);

    drop(borrowed);
    owned.close().unwrap();
}

/// True if any segment's physical operator tree closes onto an ADR-067 build set (an `ExpandInto`
/// with a `BuildSet` target, or a variable-length `Set` terminal) — proof the multi-anchor path is
/// actually exercised, so the offline-fallback test below can't be a false positive against a
/// plain-slot close.
fn stmt_has_build_set(stmt: &PhysicalParsedStatement) -> bool {
    match &stmt.statement {
        PhysicalStatement::Query(q) => q.segments.iter().any(plan_has_build_set),
        _ => false,
    }
}

fn plan_has_build_set(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan(op) => op_has_build_set(op),
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Create { input, .. }
        | PhysicalPlan::SetProp { input, .. }
        | PhysicalPlan::Remove { input, .. }
        | PhysicalPlan::Delete { input, .. } => plan_has_build_set(input),
    }
}

fn op_has_build_set(op: &PhysicalOp) -> bool {
    match op {
        PhysicalOp::ExpandInto {
            target: PhysicalCloseTarget::BuildSet { .. },
            ..
        } => true,
        PhysicalOp::VarLengthExpand {
            target: PhysicalVarTarget::Set { .. },
            ..
        } => true,
        PhysicalOp::ResidualFilter { child, .. }
        | PhysicalOp::Expand { child, .. }
        | PhysicalOp::ExpandInto { child, .. }
        | PhysicalOp::VarLengthExpand { child, .. }
        | PhysicalOp::ApplySeek { child, .. } => op_has_build_set(child),
        PhysicalOp::ApplyUnwind { child, .. } => child.as_deref().is_some_and(op_has_build_set),
        PhysicalOp::Unit { .. }
        | PhysicalOp::EmptyScan { .. }
        | PhysicalOp::Unsupported { .. }
        | PhysicalOp::AllNodesScan { .. }
        | PhysicalOp::LabelScan { .. }
        | PhysicalOp::NodeByIdSeek { .. }
        | PhysicalOp::IndexSeekScan { .. } => false,
    }
}

#[test]
fn build_set_offline_falls_back_to_a_label_superset_not_an_empty_set() {
    // Regression for the slice-13 reviewer finding. An ADR-067 multi-anchor closure builds a
    // membership set from an index seek. If that index goes offline *between planning and execution*
    // (the ADR-068 plan/exec skew window), `build_set` must fall back to the key's full label set
    // (a superset the residual then prunes) — NOT an empty set. An empty membership set makes
    // `ExpandInto` reject every neighbor, and a residual filter can only remove rows, so the query
    // would silently collapse to zero rows instead of returning the matching path.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("build-set-offline").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);

    // a(A) -> m(X) -> b(B); m also -> d(D), a distractor the build target's residual must prune.
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let m = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("X".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let d = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("D".into()))]))
        .unwrap();
    w.create_edge(a, m, s.knows, PropMap::new()).unwrap();
    w.create_edge(m, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(m, d, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    // Online :Person(name) index with one entry per node. Two literal-equality anchors in a single
    // component (name='A' and name='B') is exactly what makes the planner pick an ADR-067 build set.
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(s.person, s.name, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    for (node, name) in [(a, "A"), (m, "X"), (b, "B"), (d, "D")] {
        let enc = grax_storage::order_key::encode(&Value::Str(name.into())).unwrap();
        w.prop_index_insert(index_id, generation, &enc, node)
            .unwrap();
    }
    w.commit().unwrap();

    // Plan + lower against the ONLINE index.
    let src =
        "MATCH (a:Person {name: 'A'})-[:KNOWS]->(m:Person)-[:KNOWS]->(b:Person {name: 'B'}) RETURN m.name";
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|seg| (seg.scope.clone(), seg.carried.clone()))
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

    assert!(
        stmt_has_build_set(&physical),
        "planner must pick an ADR-067 build set for this two-anchor pattern"
    );

    let params = HashMap::new();
    let gov = MemoryGovernor::new(1 << 20);

    // Online execution: the seek is live; the only path is a -> m -> b, so RETURN m.name is ["X"].
    let topo_online = StoreProductTopology::new(db.snapshot_read().unwrap());
    let cat_online = db.catalog().unwrap();
    let rs_online = execute(
        &physical,
        &scopes,
        &topo_online,
        &cat_online,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap();
    assert_eq!(
        strings(&rs_online, 0),
        vec!["X".to_string()],
        "online seek answer"
    );

    // Take the index offline (a `Building` generation's physical keys are not queryable) — the
    // plan/exec skew ADR-068's fallback exists for.
    let w = db.begin_write().unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();

    // Offline execution of the SAME physical plan: the build_set fallback must reproduce the online
    // answer exactly (a label superset pruned by the residual), never collapse to zero rows.
    let topo_offline = StoreProductTopology::new(db.snapshot_read().unwrap());
    let cat_offline = db.catalog().unwrap();
    let rs_offline = execute(
        &physical,
        &scopes,
        &topo_offline,
        &cat_offline,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap();
    assert_eq!(
        strings(&rs_offline, 0),
        vec!["X".to_string()],
        "offline build_set fallback must match the online answer, not silently return zero rows"
    );

    drop(cat_offline);
    drop(topo_offline);
    drop(cat_online);
    drop(topo_online);
    drop(view);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn var_length_build_set_offline_falls_back_to_a_label_superset() {
    // Defense-in-depth for the same class as the fixed-length test above, but via a *variable-length*
    // `Set` terminal (`PhysicalVarTarget::Set`) — it shares `build_set`, so the fix covers it, but the
    // var-length terminal-membership + trail path is worth pinning on its own. Same skew scenario: an
    // ADR-067 build set from an index seek that goes offline between planning and execution must fall
    // back to the label superset (pruned by the residual), never an empty set that yields zero rows.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-build-set-offline").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);

    // a(A) -> x(X) -> b(B): a 2-hop KNOWS path. x is reachable at 1 hop and is a `Person`, so it lands
    // in the offline label superset and must be pruned by the terminal residual (name='B') — proving
    // the residual, not the seek, is what restricts the answer.
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let x = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("X".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    w.create_edge(a, x, s.knows, PropMap::new()).unwrap();
    w.create_edge(x, b, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(s.person, s.name, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    for (node, name) in [(a, "A"), (x, "X"), (b, "B")] {
        let enc = grax_storage::order_key::encode(&Value::Str(name.into())).unwrap();
        w.prop_index_insert(index_id, generation, &enc, node)
            .unwrap();
    }
    w.commit().unwrap();

    let src = "MATCH (a:Person {name: 'A'})-[:KNOWS*1..2]->(b:Person {name: 'B'}) RETURN b.name";
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|seg| (seg.scope.clone(), seg.carried.clone()))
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

    assert!(
        stmt_has_build_set(&physical),
        "planner must pick a variable-length build-set terminal for this two-anchor pattern"
    );

    let params = HashMap::new();
    let gov = MemoryGovernor::new(1 << 20);

    let topo_online = StoreProductTopology::new(db.snapshot_read().unwrap());
    let cat_online = db.catalog().unwrap();
    let rs_online = execute(
        &physical,
        &scopes,
        &topo_online,
        &cat_online,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap();
    assert_eq!(
        strings(&rs_online, 0),
        vec!["B".to_string()],
        "online seek answer: only b is reachable in 1..2 hops AND named B"
    );

    let w = db.begin_write().unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();

    let topo_offline = StoreProductTopology::new(db.snapshot_read().unwrap());
    let cat_offline = db.catalog().unwrap();
    let rs_offline = execute(
        &physical,
        &scopes,
        &topo_offline,
        &cat_offline,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap();
    assert_eq!(
        strings(&rs_offline, 0),
        vec!["B".to_string()],
        "offline var-length build_set fallback must match the online answer, not return zero rows"
    );

    drop(cat_offline);
    drop(topo_offline);
    drop(cat_online);
    drop(topo_online);
    drop(view);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// Plans `src` against `db` without executing, returning the lowered physical statement and its
/// per-segment scopes -- the pair a test needs both to inspect a specific operator's fields and to
/// then execute that exact plan (mirrors `run_with`'s planning half, minus its own `execute` call).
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

fn execute_physical(
    db: &Database,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
) -> Result<ResultSet, ExecError> {
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        physical,
        scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

/// The single `VarLengthExpand` node in `stmt`'s (one-segment) operator tree -- every test below
/// plans a statement with exactly one variable-length relationship, so a panic here means the test's
/// own fixture/query is wrong, not the production code under test.
fn find_var_length(stmt: &PhysicalParsedStatement) -> &PhysicalOp {
    fn in_op(op: &PhysicalOp) -> Option<&PhysicalOp> {
        match op {
            PhysicalOp::VarLengthExpand { .. } => Some(op),
            PhysicalOp::ResidualFilter { child, .. }
            | PhysicalOp::Expand { child, .. }
            | PhysicalOp::ExpandInto { child, .. }
            | PhysicalOp::ApplySeek { child, .. } => in_op(child),
            PhysicalOp::ApplyUnwind { child, .. } => child.as_deref().and_then(in_op),
            PhysicalOp::Unit { .. }
            | PhysicalOp::EmptyScan { .. }
            | PhysicalOp::Unsupported { .. }
            | PhysicalOp::AllNodesScan { .. }
            | PhysicalOp::LabelScan { .. }
            | PhysicalOp::NodeByIdSeek { .. }
            | PhysicalOp::IndexSeekScan { .. } => None,
        }
    }
    fn in_plan(plan: &PhysicalPlan) -> Option<&PhysicalOp> {
        match plan {
            PhysicalPlan::Scan(op) => in_op(op),
            PhysicalPlan::Selection { input, .. }
            | PhysicalPlan::Projection { input, .. }
            | PhysicalPlan::Aggregate { input, .. }
            | PhysicalPlan::OrderBy { input, .. }
            | PhysicalPlan::Skip { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Create { input, .. }
            | PhysicalPlan::SetProp { input, .. }
            | PhysicalPlan::Remove { input, .. }
            | PhysicalPlan::Delete { input, .. } => in_plan(input),
        }
    }
    match &stmt.statement {
        PhysicalStatement::Query(q) => {
            q.segments.iter().find_map(in_plan).expect(
                "expected exactly one VarLengthExpand node in this test's own fixture query",
            )
        }
        other => panic!("expected a Query statement, got {other:?}"),
    }
}

/// The hydrated edge ids inside a `ResultCell::List` cell, in list order -- panics (a test-fixture
/// bug, not production behavior) if the cell isn't a list or any element isn't a hydrated edge.
fn edge_list(rs: &ResultSet, r: usize, c: usize) -> Vec<EdgeId> {
    match &rs.rows[r][c] {
        ResultCell::List(items) => items
            .iter()
            .map(|item| match item {
                ResultCell::Edge(e) => e.id,
                other => panic!("expected an Edge inside the list, got {other:?}"),
            })
            .collect(),
        other => panic!("expected a List at [{r}][{c}], got {other:?}"),
    }
}

/// Depth-first search for a rendered node by name, mirroring `phase4_explain.rs`'s own local helper
/// of the same name (that one is private to its own test binary, so this file needs its own copy).
fn find_by_name<'a>(node: &'a PlanNode, name: &str) -> Option<&'a PlanNode> {
    if node.name == name {
        return Some(node);
    }
    node.children.iter().find_map(|c| find_by_name(c, name))
}

fn has_arg(node: &PlanNode, key: &str, needle: &str) -> bool {
    node.args
        .iter()
        .any(|(k, v)| k == key && v.contains(needle))
}

/// An online `:Person(name)` index seeded with one entry per `(node, name)` pair -- the exact
/// construction `var_length_build_set_offline_falls_back_to_a_label_superset` above already uses to
/// force an ADR-067 multi-anchor build set: with every named anchor at equal tier/cardinality,
/// `select_multi_anchor_pair`'s `(tier, card, slot.0)` tie-break always makes the lower-slot anchor
/// the `Build` side, so the *other* endpoint drives physical traversal -- the one deterministic way
/// to force `driving_side` to swap and produce `EdgeOrder::Reversed`.
fn seed_person_name_index(db: &Database, s: &Schema, entries: &[(NodeId, &str)]) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(s.person, s.name, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    for (node, name) in entries {
        let enc = grax_storage::order_key::encode(&Value::Str((*name).into())).unwrap();
        w.prop_index_insert(index_id, generation, &enc, *node)
            .unwrap();
    }
    w.commit().unwrap();
}

#[test]
fn named_var_length_any_binds_edge_list_in_written_order() {
    // A->B->C, both edges distinguishable by `since`. A fresh (PhysicalVarTarget::Any), outgoing,
    // written-left-to-right pattern: `driving_side` selects `a` (already bound), so `edge_order` is
    // `AsWritten` and the raw DFS order (which starts at `a`) already matches written order.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-any-written").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    let e_ab = w
        .create_edge(a, b, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    let e_bc = w
        .create_edge(b, c, s.knows, props(&[(s.since, Value::Int(2021))]))
        .unwrap();
    w.commit().unwrap();

    let (physical, scopes) = plan(
        db,
        "MATCH (a:Person {name:'A'})-[p:KNOWS*1..2]->(b) RETURN p",
    );

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            target,
            from,
            to,
            edge,
            edge_order,
            direction,
            ..
        } => {
            assert!(
                matches!(target, PhysicalVarTarget::Any),
                "expected a fresh target, got {target:?}"
            );
            assert_eq!(*from, Slot(0));
            assert_eq!(*to, Slot(2));
            assert_eq!(*edge, Some(Slot(1)));
            assert_eq!(*edge_order, EdgeOrder::AsWritten);
            assert_eq!(*direction, TopoDirection::Outgoing);
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    // The required EXPLAIN-field proof, folded into this already-required behavioral test rather
    // than a ninth test: both new fields must be rendered, exactly.
    let doc = render_plan(&physical);
    let node = find_by_name(&doc.segments[0], "VarLengthExpand")
        .expect("expected a rendered VarLengthExpand node");
    assert!(has_arg(node, "edge", "Some(Slot(1))"));
    assert!(has_arg(node, "edge_order", "AsWritten"));

    let rs = execute_physical(db, &physical, &scopes).expect("execution ok");
    assert_eq!(rs.rows.len(), 2);
    let mut lists: Vec<Vec<EdgeId>> = (0..rs.rows.len()).map(|r| edge_list(&rs, r, 0)).collect();
    lists.sort_by_key(|l| l.len());
    assert_eq!(
        lists[0].len(),
        1,
        "the one-hop row proves list-shapedness only"
    );
    assert_eq!(
        lists[1],
        vec![e_ab, e_bc],
        "the two-hop row's written order must be [A->B, B->C]"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn named_var_length_node_target_binds_cycle_edge_list() {
    // A<->B via two distinct KNOWS edges: A-[e_ab]->B and B-[e_ba]->A. The repeated node variable
    // `a` at both ends of the pattern forces `PhysicalVarTarget::Node` (`lower_close`'s Node-target
    // case) and makes `rel.from == rel.to`, so `driving_side` cannot swap: `edge_order` is always
    // `AsWritten` here.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-node-cycle").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let e_ab = w
        .create_edge(a, b, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    let e_ba = w
        .create_edge(b, a, s.knows, props(&[(s.since, Value::Int(2021))]))
        .unwrap();
    w.commit().unwrap();

    let (physical, scopes) = plan(
        db,
        "MATCH (a:Person {name:'A'})-[p:KNOWS*1..2]->(a) RETURN p",
    );

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            target,
            from,
            to,
            edge,
            edge_order,
            ..
        } => {
            assert!(
                matches!(target, PhysicalVarTarget::Node(s) if *s == Slot(0)),
                "expected a Node(Slot(0)) target, got {target:?}"
            );
            assert_eq!(*from, Slot(0));
            assert_eq!(*to, Slot(0));
            assert_eq!(*edge, Some(Slot(1)));
            assert_eq!(*edge_order, EdgeOrder::AsWritten);
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    let rs = execute_physical(db, &physical, &scopes).expect("execution ok");
    // The one-hop attempt ends at B, which fails the bound-node (a) target; only the two-hop path
    // closes the cycle back to A.
    assert_eq!(rs.rows.len(), 1, "got {:?}", rs.rows);
    assert_eq!(edge_list(&rs, 0, 0), vec![e_ab, e_ba]);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn named_var_length_set_target_reverses_inverted_traversal() {
    // A->X->B, an online :Person(name) index over all three (equal cardinality 1), forcing the
    // ADR-067 multi-anchor build set the offline-fallback test above already exercises. Slot
    // allocation order is a=Slot(0), p=Slot(1), b=Slot(2), so the (tier, card, slot.0) tie-break
    // always makes `a` the Build anchor and `b` the Probe -- physical traversal is driven from `b`,
    // opposite the written pattern, so `driving_side` swaps and `edge_order` must be `Reversed`.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-set-reversed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let x = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("X".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let e_ax = w
        .create_edge(a, x, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    let e_xb = w
        .create_edge(x, b, s.knows, props(&[(s.since, Value::Int(2021))]))
        .unwrap();
    w.commit().unwrap();
    seed_person_name_index(db, &s, &[(a, "A"), (x, "X"), (b, "B")]);

    let (physical, scopes) = plan(
        db,
        "MATCH (a:Person {name:'A'})-[p:KNOWS*1..2]->(b:Person {name:'B'}) RETURN p",
    );

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            target,
            from,
            to,
            edge,
            direction,
            edge_order,
            ..
        } => {
            assert!(
                matches!(target, PhysicalVarTarget::Set { .. }),
                "expected a build-set target, got {target:?}"
            );
            assert_eq!(
                *from,
                Slot(2),
                "physical traversal must drive from the probe endpoint b"
            );
            assert_eq!(*to, Slot(0));
            assert_eq!(*edge, Some(Slot(1)));
            assert_eq!(*direction, TopoDirection::Incoming);
            assert_eq!(*edge_order, EdgeOrder::Reversed);
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    let rs = execute_physical(db, &physical, &scopes).expect("execution ok");
    assert_eq!(rs.rows.len(), 1, "got {:?}", rs.rows);
    assert_eq!(
        edge_list(&rs, 0, 0),
        vec![e_ax, e_xb],
        "raw physical DFS from b produces [e_xb, e_ax]; the conversion must reverse it once"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn named_var_length_inline_edge_property_filter_remains_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-inline-filter").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![s.person], PropMap::new()).unwrap();
    let b = w.create_node(vec![s.person], PropMap::new()).unwrap();
    w.create_edge(a, b, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    w.commit().unwrap();

    let (physical, scopes) = plan(db, "MATCH (a)-[p:KNOWS*1..2 {since: 2020}]->(b) RETURN p");

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            edge_prop_filters,
            edge_pushed_where,
            ..
        } => {
            assert!(
                !edge_prop_filters.is_empty(),
                "expected the inline relationship-property filter in edge_prop_filters"
            );
            assert!(edge_pushed_where.is_empty());
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    let err = execute_physical(db, &physical, &scopes).expect_err("must be rejected");
    assert!(
        matches!(
            &err,
            ExecError::Unsupported(msg)
                if *msg == "per-hop edge-property filter on a variable-length relationship"
        ),
        "expected the exact per-hop-filter Unsupported error, got {err:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn named_var_length_pushed_where_edge_filter_remains_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-pushed-where-filter").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![s.person], PropMap::new()).unwrap();
    let b = w.create_node(vec![s.person], PropMap::new()).unwrap();
    w.create_edge(a, b, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    w.commit().unwrap();

    let (physical, scopes) = plan(
        db,
        "MATCH (a)-[p:KNOWS*1..2]->(b) WHERE p.since > 2000 RETURN p",
    );

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            edge_prop_filters,
            edge_pushed_where,
            ..
        } => {
            assert!(edge_prop_filters.is_empty());
            assert!(
                !edge_pushed_where.is_empty(),
                "expected the WHERE conjunct pushed into edge_pushed_where"
            );
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    let err = execute_physical(db, &physical, &scopes).expect_err("must be rejected");
    assert!(
        matches!(
            &err,
            ExecError::Unsupported(msg)
                if *msg == "per-hop edge-property filter on a variable-length relationship"
        ),
        "expected the identical exact Unsupported error test 4 asserts, via the distinct pushdown \
         route"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn named_var_length_incoming_as_written_preserves_dfs_edge_order() {
    // The same A->B->C chain as the first test, but written incoming from the chain's tail: `a` is
    // the pattern's written-left endpoint (bound to C), so `driving_side` selects `rel.from` without
    // swapping (`edge_order == AsWritten`) even though the arrow points left. Physical traversal
    // follows in-edges starting at C: C<-B (e_bc) first, then B<-A (e_ab) -- `AsWritten` passes that
    // raw DFS order through unchanged, so the expected list is [e_bc, e_ab], NOT [e_ab, e_bc]. An
    // implementation that (wrongly) reverses because `direction == Incoming` would produce the
    // latter and fail this assertion.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-incoming-as-written").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let c = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("C".into()))]))
        .unwrap();
    let e_ab = w
        .create_edge(a, b, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    let e_bc = w
        .create_edge(b, c, s.knows, props(&[(s.since, Value::Int(2021))]))
        .unwrap();
    w.commit().unwrap();

    let (physical, scopes) = plan(
        db,
        "MATCH (a:Person {name:'C'})<-[p:KNOWS*1..2]-(b) RETURN p",
    );

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            from,
            to,
            edge,
            direction,
            edge_order,
            ..
        } => {
            assert_eq!(
                *from,
                Slot(0),
                "rel.from (the written-left endpoint, C) must drive"
            );
            assert_eq!(*to, Slot(2));
            assert_eq!(*edge, Some(Slot(1)));
            assert_eq!(*direction, TopoDirection::Incoming);
            assert_eq!(*edge_order, EdgeOrder::AsWritten);
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    let rs = execute_physical(db, &physical, &scopes).expect("execution ok");
    let mut lists: Vec<Vec<EdgeId>> = (0..rs.rows.len()).map(|r| edge_list(&rs, r, 0)).collect();
    lists.sort_by_key(|l| l.len());
    assert_eq!(lists.len(), 2, "got {lists:?}");
    let two_hop = &lists[1];
    assert_eq!(
        *two_hop,
        vec![e_bc, e_ab],
        "AsWritten must pass the raw incoming-DFS order through unchanged, not reverse it"
    );
    assert_ne!(
        *two_hop,
        vec![e_ab, e_bc],
        "an implementation that reverses on direction == Incoming would wrongly produce this order"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn named_var_length_undirected_set_target_uses_explicit_reversed_order() {
    // Reuses test 3's A->X->B build-set construction, but with an undirected pattern (no
    // arrowhead). `direction` stays `TopoDirection::Both` through inversion (`invert_direction(Both)
    // == Both`), proving direction alone carries zero swap information here -- `edge_order` is the
    // only signal that can drive the conversion correctly.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("varlen-undirected-reversed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let x = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("X".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    let e_ax = w
        .create_edge(a, x, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    let e_xb = w
        .create_edge(x, b, s.knows, props(&[(s.since, Value::Int(2021))]))
        .unwrap();
    w.commit().unwrap();
    seed_person_name_index(db, &s, &[(a, "A"), (x, "X"), (b, "B")]);

    let (physical, scopes) = plan(
        db,
        "MATCH (a:Person {name:'A'})-[p:KNOWS*1..2]-(b:Person {name:'B'}) RETURN p",
    );

    match find_var_length(&physical) {
        PhysicalOp::VarLengthExpand {
            target,
            from,
            to,
            edge,
            direction,
            edge_order,
            ..
        } => {
            assert!(matches!(target, PhysicalVarTarget::Set { .. }));
            assert_eq!(*from, Slot(2));
            assert_eq!(*to, Slot(0));
            assert_eq!(*edge, Some(Slot(1)));
            assert_eq!(
                *direction,
                TopoDirection::Both,
                "an undirected relationship's direction is unchanged by inversion"
            );
            assert_eq!(*edge_order, EdgeOrder::Reversed);
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    let rs = execute_physical(db, &physical, &scopes).expect("execution ok");
    assert_eq!(rs.rows.len(), 1, "got {:?}", rs.rows);
    assert_eq!(
        edge_list(&rs, 0, 0),
        vec![e_ax, e_xb],
        "despite raw physical traversal from b producing [e_xb, e_ax], the visible result must be \
         restored to written order"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// An un-interned property key on an entity base reads as `NULL`, never as an error.
///
/// This pins the one `read_property` arm whose call-site shape changed when the catalog
/// de-intern lookup was moved out of the function prologue into the two entity branches that can
/// actually use it: a key that was never interned has no `PropKeyId`, so it cannot be a stored
/// property and must fold to `NULL` (missing ≡ null, ADR-069) for a node base *and* an edge base.
/// Nothing else in the suite drives an unknown key against a real hydrated entity, so without
/// this a regression there would surface only as a wrong answer in production.
#[test]
fn unknown_property_key_on_an_entity_reads_as_null() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unknown-propkey-null").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let a = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("A".into()))]))
        .unwrap();
    let b = w
        .create_node(vec![s.person], props(&[(s.name, Value::Str("B".into()))]))
        .unwrap();
    w.create_edge(a, b, s.knows, props(&[(s.since, Value::Int(2020))]))
        .unwrap();
    w.commit().unwrap();

    // Node base. `nosuchkey` is never interned anywhere in this database.
    let rs = run(db, "MATCH (n:Person {name: 'A'}) RETURN n.nosuchkey");
    assert_eq!(rs.rows.len(), 1, "the node still matches");
    assert!(
        matches!(rs.rows[0][0], ResultCell::Value(Value::Null)),
        "an un-interned key on a node is NULL, not an error: {:?}",
        rs.rows[0][0]
    );

    // Edge base — the branch that hydrates unconditionally, so it must still fold to NULL after
    // the lookup rather than propagating anything.
    let rs = run(
        db,
        "MATCH (:Person {name: 'A'})-[r:KNOWS]->(:Person) RETURN r.nosuchkey",
    );
    assert_eq!(rs.rows.len(), 1, "the edge still matches");
    assert!(
        matches!(rs.rows[0][0], ResultCell::Value(Value::Null)),
        "an un-interned key on an edge is NULL, not an error: {:?}",
        rs.rows[0][0]
    );

    // Control: an interned key that the entity simply lacks is also NULL, so the assertions above
    // are about the un-interned path specifically and not about property reads in general.
    let rs = run(db, "MATCH (n:Person {name: 'A'}) RETURN n.since");
    assert!(
        matches!(rs.rows[0][0], ResultCell::Value(Value::Null)),
        "an interned-but-absent key is NULL too: {:?}",
        rs.rows[0][0]
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ---- names introduced by a `WITH`, as seen by that `WITH`'s own clauses ----

/// Three people in a `KNOWS` chain, `A(40) -> B(20) -> C(35)`, with `check` run against them.
fn with_knows_chain(tag: &str, check: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let ids: Vec<NodeId> = [("A", 40), ("B", 20), ("C", 35)]
        .into_iter()
        .map(|(name, age)| {
            w.create_node(
                vec![s.person],
                props(&[(s.name, Value::Str(name.into())), (s.age, Value::Int(age))]),
            )
            .unwrap()
        })
        .collect();
    w.create_edge(ids[0], ids[1], s.knows, PropMap::new())
        .unwrap();
    w.create_edge(ids[1], ids[2], s.knows, PropMap::new())
        .unwrap();
    w.commit().unwrap();

    check(db);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn with_where_reads_a_computed_alias() {
    with_knows_chain("with-where-computed", |db| {
        let rs = run(db, "MATCH (a:Person) WITH a.age AS n WHERE n > 30 RETURN n");
        assert_eq!(ints(&rs, 0), vec![35, 40]);
    });
}

#[test]
fn with_where_reads_a_renamed_node() {
    with_knows_chain("with-where-renamed", |db| {
        let rs = run(
            db,
            "MATCH (a:Person) WITH a AS p WHERE p.age > 30 RETURN p.name",
        );
        assert_eq!(strings(&rs, 0), vec!["A", "C"]);
    });
}

#[test]
fn with_where_reads_an_aggregate_alias() {
    with_knows_chain("with-where-aggregate", |db| {
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) WITH a, count(b) AS c WHERE c > 0 RETURN a.name",
        );
        assert_eq!(strings(&rs, 0), vec!["A", "B"]);
        let rs = run(
            db,
            "MATCH (a:Person) WITH count(a) AS total WHERE total > 2 RETURN total",
        );
        assert_eq!(ints(&rs, 0), vec![3]);
    });
}

#[test]
fn with_where_reads_an_alias_after_distinct_order_and_limit() {
    with_knows_chain("with-where-window", |db| {
        let rs = run(
            db,
            "MATCH (a:Person) WITH DISTINCT a.age AS n ORDER BY n SKIP 0 LIMIT 2 WHERE n > 30 \
             RETURN n",
        );
        assert_eq!(ints(&rs, 0), vec![35]);
    });
}

#[test]
fn with_where_reads_the_new_value_of_a_name_already_in_scope() {
    with_knows_chain("with-where-shadow", |db| {
        let src = "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a WHERE a.name = 'C' RETURN a.name";
        assert_eq!(strings(&run(db, src), 0), vec!["C"]);
        // `A` is only ever the old `a`, never a renamed `b`.
        let src = "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a WHERE a.name = 'A' RETURN a.name";
        assert_eq!(run(db, src).rows.len(), 0);
        let src = "MATCH (a:Person) WITH a.age AS a WHERE a > 30 RETURN a";
        assert_eq!(ints(&run(db, src), 0), vec![35, 40]);
    });
}

#[test]
fn with_where_reads_swapped_names() {
    with_knows_chain("with-where-swap", |db| {
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a, a AS b WHERE a.name = 'B' RETURN b.name",
        );
        assert_eq!(strings(&rs, 0), vec!["A"]);
    });
}

#[test]
fn with_rename_onto_a_name_already_in_scope_carries_the_renamed_value() {
    with_knows_chain("with-rename-shadow", |db| {
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a RETURN a.name",
        );
        assert_eq!(strings(&rs, 0), vec!["B", "C"]);
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a MATCH (a)-[:KNOWS]->(c) RETURN c.name",
        );
        assert_eq!(strings(&rs, 0), vec!["C"]);
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a ORDER BY a.name DESC LIMIT 1 RETURN a.name",
        );
        assert_eq!(strings(&rs, 0), vec!["C"]);
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) WITH b AS a, count(*) AS n RETURN a.name",
        );
        assert_eq!(strings(&rs, 0), vec!["B", "C"]);
    });
}

#[test]
fn skip_and_limit_take_parameters_and_constant_expressions() {
    with_knows_chain("skip-limit-constant", |db| {
        let params = HashMap::from([("s".to_string(), Value::Int(1))]);
        let rows = |src: &str| {
            let rs = run_with(db, src, &params, Caps::default()).expect("execution ok");
            ints(&rs, 0)
        };
        let src = "MATCH (a:Person) RETURN a.age ORDER BY a.age SKIP $s LIMIT 1 + 1";
        assert_eq!(rows(src), vec![35, 40]);
        let src = "MATCH (a:Person) WITH a.age AS n ORDER BY n SKIP $s + 1 LIMIT coalesce($s, 3) \
                   RETURN n";
        assert_eq!(rows(src), vec![40]);
    });
}

/// `LIMIT` under an aggregate ends without pulling its input again.
#[test]
fn a_limit_under_an_aggregate_counts_the_one_collected_row() {
    let target = TemporaryDatabaseTarget::reserve("limit-under-aggregate").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let s = schema(db);
    for name in ["a", "b"] {
        let name = (s.name, Value::Str(name.to_owned()));
        db.create_node(vec![s.person], props(&[name]))
            .expect("node");
    }
    for src in [
        "MATCH (n) WITH collect(n.name) AS xs LIMIT 1 RETURN count(*)",
        "MATCH (n) WITH collect(n.name) AS xs ORDER BY xs LIMIT 1 RETURN count(*)",
    ] {
        let rs = run_with(db, src, &HashMap::new(), Caps::default()).expect(src);
        assert_eq!(format!("{:?}", rs.rows), "[[Value(Int(1))]]", "{src}");
    }
}
