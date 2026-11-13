//! Phase 4 slice 14 gate: `Aggregate` + `ORDER BY`/`Sort` + `DISTINCT`-on-`EvalCell`
//! (`plan/4/phase-4-slices.md` slice 14). `aggregate_semantics_matches_spec` drives the six aggregate
//! functions against the committed `testkit/vectors/aggregate.json` vectors (spec-exact edge cases);
//! the rest execute whole queries end-to-end against one real on-disk `Database`, like `phase4_exec`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{
    DatabaseId, EdgeSnapshot, LabelId, MemoryGovernor, NodeId, NodeSnapshot, PathSnapshot,
    PropKeyId, PropMap, RelTypeId, ResultCell, Value,
};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    select_seed_and_order, BoundStatement, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::vectors::{aggregate_cases, AggExpect};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{aggregate_over, AggKind, Caps, EvalCell, TraverseError};

// ============================================================================================
// 1. aggregate_semantics_matches_spec — the six functions against the pinned vectors.
// ============================================================================================

fn agg_kind(func: &str) -> AggKind {
    match func {
        "count_star" => AggKind::CountStar,
        "count" => AggKind::Count,
        "sum" => AggKind::Sum,
        "avg" => AggKind::Avg,
        "min" => AggKind::Min,
        "max" => AggKind::Max,
        "collect" => AggKind::Collect,
        other => panic!("unknown aggregate fn {other}"),
    }
}

/// Non-hydrating `ResultCell` -> `EvalCell` (entities become identity refs, dropping lineage).
fn to_cell(rc: &ResultCell) -> EvalCell {
    match rc {
        ResultCell::Value(v) => EvalCell::Value(v.clone()),
        ResultCell::Node(s) => EvalCell::NodeRef(s.id),
        ResultCell::Edge(s) => EvalCell::EdgeRef(s.id),
        ResultCell::Path(p) => EvalCell::PathRef {
            nodes: p.nodes.clone(),
            edges: p.edges.clone(),
        },
        ResultCell::List(xs) => EvalCell::List(xs.iter().map(to_cell).collect()),
        ResultCell::Map(m) => {
            EvalCell::Map(m.iter().map(|(k, v)| (k.clone(), to_cell(v))).collect())
        }
    }
}

/// The lineage stamped on the first entity in a cell tree (all entities in one case share it).
fn db_of(rc: &ResultCell) -> Option<DatabaseId> {
    match rc {
        ResultCell::Node(s) => Some(s.db),
        ResultCell::Edge(s) => Some(s.db),
        ResultCell::Path(p) => Some(p.db),
        ResultCell::List(xs) => xs.iter().find_map(db_of),
        ResultCell::Map(m) => m.values().find_map(db_of),
        ResultCell::Value(_) => None,
    }
}

/// `EvalCell` -> comparison `ResultCell` (entities id-only, mirroring the vectors' entity encoding).
fn from_cell(c: &EvalCell, db: DatabaseId) -> ResultCell {
    match c {
        EvalCell::Empty => ResultCell::Value(Value::Null),
        EvalCell::Value(v) => ResultCell::Value(v.clone()),
        EvalCell::NodeRef(n) => ResultCell::Node(NodeSnapshot {
            db,
            id: *n,
            labels: Vec::new(),
            props: BTreeMap::new(),
        }),
        EvalCell::EdgeRef(e) => ResultCell::Edge(EdgeSnapshot {
            db,
            id: *e,
            ty: RelTypeId(0),
            src: NodeId(0),
            dst: NodeId(0),
            props: BTreeMap::new(),
        }),
        EvalCell::PathRef { nodes, edges } => ResultCell::Path(PathSnapshot {
            db,
            nodes: nodes.clone(),
            edges: edges.clone(),
        }),
        EvalCell::List(xs) => ResultCell::List(xs.iter().map(|x| from_cell(x, db)).collect()),
        EvalCell::Map(m) => ResultCell::Map(
            m.iter()
                .map(|(k, v)| (k.clone(), from_cell(v, db)))
                .collect(),
        ),
    }
}

/// Strict structural equality of two `ResultCell`s for the vector gate — distinguishes `Int` from
/// `Float` (unlike `group_eq`, which treats `Int(6) == Float(6.0)`), so the spec's result-*type*
/// guarantees are actually enforced. Floats compare by value with `NaN == NaN` (a `sum`/`avg`/`max`
/// may legitimately yield `NaN`); nodes/edges/paths fall back to identity equality.
fn strict_cell_eq(a: &ResultCell, b: &ResultCell) -> bool {
    match (a, b) {
        (ResultCell::Value(x), ResultCell::Value(y)) => strict_val_eq(x, y),
        (ResultCell::List(xs), ResultCell::List(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys).all(|(p, q)| strict_cell_eq(p, q))
        }
        (ResultCell::Map(xs), ResultCell::Map(ys)) => {
            xs.len() == ys.len()
                && xs
                    .iter()
                    .zip(ys)
                    .all(|((kx, x), (ky, y))| kx == ky && strict_cell_eq(x, y))
        }
        // Nodes/edges/paths compare by identity (their total-order `Eq`).
        _ => a.group_eq(b),
    }
}

/// Strict `Value` equality: same variant AND same value, so `Int(6) != Float(6.0)`. `Float` compares
/// by value with `NaN == NaN` (and `-0.0 == 0.0`, matching IEEE `==`).
fn strict_val_eq(a: &Value, b: &Value) -> bool {
    use Value::*;
    match (a, b) {
        (Null, Null) => true,
        (Bool(x), Bool(y)) => x == y,
        (Int(x), Int(y)) => x == y,
        (Float(x), Float(y)) => x == y || (x.is_nan() && y.is_nan()),
        (Str(x), Str(y)) => x == y,
        (Bytes(x), Bytes(y)) => x == y,
        (List(x), List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| strict_val_eq(p, q))
        }
        (Map(x), Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|((kx, p), (ky, q))| kx == ky && strict_val_eq(p, q))
        }
        _ => false,
    }
}

#[test]
fn aggregate_semantics_matches_spec() {
    for case in aggregate_cases() {
        let kind = agg_kind(&case.func);
        let db = case.inputs.iter().find_map(db_of).unwrap_or(DatabaseId(0));
        let cells: Vec<EvalCell> = case.inputs.iter().map(to_cell).collect();
        let got = aggregate_over(kind, cells, db);
        let label = case.note.clone().unwrap_or_else(|| case.func.clone());
        match case.expect {
            AggExpect::Overflow => {
                assert!(
                    matches!(got, Err(TraverseError::Arithmetic(_))),
                    "{}/{label}: expected ArithmeticOverflow, got {got:?}",
                    case.func
                );
            }
            AggExpect::Cell(expected) => {
                let got =
                    got.unwrap_or_else(|e| panic!("{}/{label}: unexpected error {e}", case.func));
                let got_rc = from_cell(&got, db);
                // Strict structural equality (NOT `group_eq`, which treats `Int(6) == Float(6.0)`):
                // the spec pins result *types* (all-Int `sum` -> `Int`, `avg` -> `Float`), so the
                // gate must reject a wrong-typed-but-value-equal result. NaN is still matched (a
                // `sum`/`avg`/`max` that must yield `NaN`), and entities compare by identity.
                assert!(
                    strict_cell_eq(&got_rc, &expected),
                    "{}/{label}: got {got_rc:?}, expected {expected:?}",
                    case.func
                );
            }
        }
    }
}

// ============================================================================================
// End-to-end harness (mirrors phase4_exec): plan + execute one query against a real Database.
// ============================================================================================

struct Schema {
    person: LabelId,
    knows: RelTypeId,
    name: PropKeyId,
    age: PropKeyId,
    city: PropKeyId,
}

fn schema(db: &Database) -> Schema {
    let w = db.begin_write().unwrap();
    let s = Schema {
        person: w.intern_label("Person").unwrap(),
        knows: w.intern_reltype("KNOWS").unwrap(),
        name: w.intern_propkey("name").unwrap(),
        age: w.intern_propkey("age").unwrap(),
        city: w.intern_propkey("city").unwrap(),
    };
    w.commit().unwrap();
    s
}

fn props(pairs: &[(PropKeyId, Value)]) -> PropMap {
    pairs.iter().cloned().collect()
}

/// Alice(30,NYC) Bob(20,NYC) Carol(35,LA) Dave(25,LA); a linear KNOWS chain.
fn seed(db: &Database, s: &Schema) {
    let w = db.begin_write().unwrap();
    let person = |name: &str, age: i64, city: &str| {
        (
            vec![s.person],
            props(&[
                (s.name, Value::Str(name.into())),
                (s.age, Value::Int(age)),
                (s.city, Value::Str(city.into())),
            ]),
        )
    };
    let (al, ap) = person("Alice", 30, "NYC");
    let a = w.create_node(al, ap).unwrap();
    let (bl, bp) = person("Bob", 20, "NYC");
    let b = w.create_node(bl, bp).unwrap();
    let (cl, cp) = person("Carol", 35, "LA");
    let c = w.create_node(cl, cp).unwrap();
    let (dl, dp) = person("Dave", 25, "LA");
    let d = w.create_node(dl, dp).unwrap();
    w.create_edge(a, b, s.knows, PropMap::new()).unwrap();
    w.create_edge(b, c, s.knows, PropMap::new()).unwrap();
    w.create_edge(c, d, s.knows, PropMap::new()).unwrap();
    w.commit().unwrap();
}

fn run(db: &Database, src: &str) -> ResultSet {
    run_res(db, src).expect("execute")
}

/// Like [`run`] but surfaces the executor's `Result` (parse/bind/plan still must succeed).
fn run_res(db: &Database, src: &str) -> Result<ResultSet, grax_query::ExecError> {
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
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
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
}

fn int_at(rs: &ResultSet, r: usize, c: usize) -> i64 {
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Int(n)) => *n,
        other => panic!("row {r} col {c}: expected Int, got {other:?}"),
    }
}
fn float_at(rs: &ResultSet, r: usize, c: usize) -> f64 {
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Float(f)) => *f,
        other => panic!("row {r} col {c}: expected Float, got {other:?}"),
    }
}
fn str_at(rs: &ResultSet, r: usize, c: usize) -> String {
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Str(s)) => s.clone(),
        other => panic!("row {r} col {c}: expected Str, got {other:?}"),
    }
}

fn with_db(tag: &str, f: impl FnOnce(&Database, &Schema)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    seed(db, &s);
    f(db, &s);
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// 2. Aggregate execution.
// ============================================================================================

#[test]
fn count_star_over_all_rows() {
    with_db("count", |db, _| {
        let rs = run(db, "MATCH (a:Person) RETURN count(*) AS c");
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(int_at(&rs, 0, 0), 4);
    });
}

#[test]
fn count_star_over_empty_input_is_one_zero_row() {
    with_db("count-empty", |db, _| {
        // `:Ghost` is un-interned -> an empty scan; an ungrouped aggregate still yields one row.
        let rs = run(db, "MATCH (a:Ghost) RETURN count(*) AS c");
        assert_eq!(
            rs.rows.len(),
            1,
            "ungrouped aggregate over empty input = 1 row"
        );
        assert_eq!(int_at(&rs, 0, 0), 0);
    });
}

#[test]
fn sum_and_avg_promote_and_average() {
    with_db("sumavg", |db, _| {
        let rs = run(
            db,
            "MATCH (a:Person) RETURN sum(a.age) AS s, avg(a.age) AS av",
        );
        assert_eq!(int_at(&rs, 0, 0), 110); // 30+20+35+25
        assert_eq!(float_at(&rs, 0, 1), 27.5);
    });
}

#[test]
fn min_and_max_over_a_column() {
    with_db("minmax", |db, _| {
        let rs = run(
            db,
            "MATCH (a:Person) RETURN min(a.age) AS lo, max(a.age) AS hi",
        );
        assert_eq!(int_at(&rs, 0, 0), 20);
        assert_eq!(int_at(&rs, 0, 1), 35);
    });
}

#[test]
fn group_by_city_counts_each_group() {
    with_db("group", |db, _| {
        let rs = run(db, "MATCH (a:Person) RETURN a.city AS city, count(*) AS c");
        assert_eq!(rs.rows.len(), 2, "two cities -> two groups");
        let mut by_city: BTreeMap<String, i64> = BTreeMap::new();
        for r in 0..rs.rows.len() {
            by_city.insert(str_at(&rs, r, 0), int_at(&rs, r, 1));
        }
        assert_eq!(by_city.get("NYC"), Some(&2));
        assert_eq!(by_city.get("LA"), Some(&2));
    });
}

#[test]
fn return_nodes_and_values_groups_by_entity_identity() {
    with_db("nodes-values", |db, s| {
        // Grouping key is the node itself (identity) — each of the 4 persons is its own group.
        let rs = run(db, "MATCH (a:Person) RETURN a, count(*) AS c");
        assert_eq!(rs.rows.len(), 4);
        for r in 0..rs.rows.len() {
            assert!(matches!(&rs.rows[r][0], ResultCell::Node(n) if n.labels.contains(&s.person)));
            assert_eq!(int_at(&rs, r, 1), 1);
        }
    });
}

#[test]
fn collect_of_nodes_holds_entities() {
    with_db("collect-nodes", |db, s| {
        let rs = run(db, "MATCH (a:Person) RETURN collect(a) AS nodes");
        assert_eq!(rs.rows.len(), 1);
        match &rs.rows[0][0] {
            ResultCell::List(xs) => {
                assert_eq!(xs.len(), 4);
                assert!(xs
                    .iter()
                    .all(|c| matches!(c, ResultCell::Node(n) if n.labels.contains(&s.person))));
            }
            other => panic!("expected a list of nodes, got {other:?}"),
        }
    });
}

#[test]
fn collect_of_values_is_a_multiset() {
    with_db("collect-vals", |db, _| {
        let rs = run(db, "MATCH (a:Person) RETURN collect(a.name) AS names");
        assert_eq!(rs.rows.len(), 1);
        let mut got: Vec<String> = match &rs.rows[0][0] {
            ResultCell::List(xs) => xs
                .iter()
                .map(|c| match c {
                    ResultCell::Value(Value::Str(s)) => s.clone(),
                    other => panic!("non-string in collect: {other:?}"),
                })
                .collect(),
            other => panic!("expected list, got {other:?}"),
        };
        got.sort();
        assert_eq!(got, vec!["Alice", "Bob", "Carol", "Dave"]);
    });
}

// ============================================================================================
// 3. ORDER BY.
// ============================================================================================

#[test]
fn with_order_by_orders_the_result() {
    with_db("orderby", |db, _| {
        // Names ordered by age ascending: Bob(20) Dave(25) Alice(30) Carol(35).
        let rs = run(db, "MATCH (a:Person) RETURN a.name AS name ORDER BY a.age");
        let names: Vec<String> = (0..rs.rows.len()).map(|r| str_at(&rs, r, 0)).collect();
        assert_eq!(names, vec!["Bob", "Dave", "Alice", "Carol"]);
    });
}

#[test]
fn order_by_descending() {
    with_db("orderby-desc", |db, _| {
        let rs = run(
            db,
            "MATCH (a:Person) RETURN a.name AS name ORDER BY a.age DESC",
        );
        let names: Vec<String> = (0..rs.rows.len()).map(|r| str_at(&rs, r, 0)).collect();
        assert_eq!(names, vec!["Carol", "Alice", "Dave", "Bob"]);
    });
}

#[test]
fn ordered_collect_is_deterministic() {
    with_db("ordered-collect", |db, _| {
        // An upstream ORDER BY makes collect deterministic (aggregate-semantics §6).
        let rs = run(
            db,
            "MATCH (a:Person) WITH a.age AS age ORDER BY age RETURN collect(age) AS ages",
        );
        assert_eq!(rs.rows.len(), 1);
        let ages: Vec<i64> = match &rs.rows[0][0] {
            ResultCell::List(xs) => xs
                .iter()
                .map(|c| match c {
                    ResultCell::Value(Value::Int(n)) => *n,
                    other => panic!("non-int in ages: {other:?}"),
                })
                .collect(),
            other => panic!("expected list, got {other:?}"),
        };
        assert_eq!(ages, vec![20, 25, 30, 35]);
    });
}

// ============================================================================================
// 4. DISTINCT.
// ============================================================================================

#[test]
fn distinct_dedups_the_projection() {
    with_db("distinct", |db, _| {
        let rs = run(db, "MATCH (a:Person) RETURN DISTINCT a.city AS city");
        assert_eq!(rs.rows.len(), 2, "two distinct cities");
        let mut cities: Vec<String> = (0..rs.rows.len()).map(|r| str_at(&rs, r, 0)).collect();
        cities.sort();
        assert_eq!(cities, vec!["LA", "NYC"]);
    });
}

#[test]
fn distinct_ordered() {
    with_db("distinct-ordered", |db, _| {
        // DISTINCT then ORDER BY the deduped column.
        let rs = run(
            db,
            "MATCH (a:Person) RETURN DISTINCT a.city AS city ORDER BY city",
        );
        let cities: Vec<String> = (0..rs.rows.len()).map(|r| str_at(&rs, r, 0)).collect();
        assert_eq!(cities, vec!["LA", "NYC"]);
    });
}

// ============================================================================================
// 5. ORDER BY *over an aggregate* — by a grouping expression or an aggregate result (the
//    canonical top-N-by-count), and the unresolvable case surfaced (not silently NULL-ordered).
// ============================================================================================

#[test]
fn order_by_grouping_expression_after_aggregate() {
    with_db("orderby-groupexpr", |db, _| {
        // ORDER BY a raw grouping expression (`a.city`), not its alias.
        let rs = run(
            db,
            "MATCH (a:Person) RETURN a.city AS city, count(*) AS c ORDER BY a.city",
        );
        let cities: Vec<String> = (0..rs.rows.len()).map(|r| str_at(&rs, r, 0)).collect();
        assert_eq!(cities, vec!["LA", "NYC"]);
    });
}

#[test]
fn order_by_aggregate_result_descending() {
    with_db("orderby-agg", |db, _| {
        // Out-KNOWS per city: NYC (Alice, Bob) = 2, LA (Carol) = 1. ORDER BY count(*) DESC.
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) RETURN a.city AS city, count(*) AS c ORDER BY count(*) DESC",
        );
        let rows: Vec<(String, i64)> = (0..rs.rows.len())
            .map(|r| (str_at(&rs, r, 0), int_at(&rs, r, 1)))
            .collect();
        assert_eq!(rows, vec![("NYC".to_string(), 2), ("LA".to_string(), 1)]);
    });
}

#[test]
fn order_by_aggregate_alias() {
    with_db("orderby-agg-alias", |db, _| {
        // ORDER BY the aggregate's *alias* (the `match_projected` variable-vs-alias branch).
        let rs = run(
            db,
            "MATCH (a:Person)-[:KNOWS]->(b) RETURN a.city AS city, count(*) AS c ORDER BY c DESC",
        );
        let rows: Vec<(String, i64)> = (0..rs.rows.len())
            .map(|r| (str_at(&rs, r, 0), int_at(&rs, r, 1)))
            .collect();
        assert_eq!(rows, vec![("NYC".to_string(), 2), ("LA".to_string(), 1)]);
    });
}

#[test]
fn order_by_dropped_variable_after_aggregate_is_unsupported() {
    with_db("orderby-dropped", |db, _| {
        // `a.age` is neither a grouping key nor an aggregate result — it cannot be ordered by after
        // the group collapses. Surfaced explicitly, never silently ordered by NULL.
        let err = run_res(db, "MATCH (a:Person) RETURN count(*) AS c ORDER BY a.age").unwrap_err();
        assert!(
            matches!(err, grax_query::ExecError::Unsupported(_)),
            "expected Unsupported, got {err:?}"
        );
    });
}

// ============================================================================================
// 6. Deferrals + edge branches the reviewer flagged as untested.
// ============================================================================================

#[test]
fn grouped_aggregate_over_empty_input_is_zero_rows() {
    with_db("grouped-empty", |db, _| {
        // A *grouped* aggregate over zero matched rows yields NO rows (unlike an ungrouped one).
        let rs = run(
            db,
            "MATCH (a:Person {name: 'Nobody'}) RETURN a.city AS city, count(*) AS c",
        );
        assert_eq!(rs.rows.len(), 0);
    });
}

#[test]
fn compound_aggregate_expression_is_unsupported() {
    with_db("compound-agg", |db, _| {
        let err = run_res(db, "MATCH (a:Person) RETURN sum(a.age) + 1 AS s").unwrap_err();
        assert!(
            matches!(err, grax_query::ExecError::Unsupported(_)),
            "expected Unsupported, got {err:?}"
        );
    });
}

#[test]
fn sum_int_overflow_errors_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("sum-overflow").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    // Two ages that overflow i64 when summed — the checked sum must error, never wrap.
    for _ in 0..2 {
        w.create_node(vec![s.person], props(&[(s.age, Value::Int(i64::MAX))]))
            .unwrap();
    }
    w.commit().unwrap();
    let err = run_res(db, "MATCH (a:Person) RETURN sum(a.age) AS s").unwrap_err();
    assert!(
        matches!(
            err,
            grax_query::ExecError::Traverse(TraverseError::Arithmetic(_))
        ),
        "expected an arithmetic-overflow error, got {err:?}"
    );
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// 7. Stored-list vs runtime-list grouping keys must normalize (aggregate-semantics §7).
// ============================================================================================

/// Two `:Person`s: one carries `tags = [1, 2]` (a **stored** `Value::List`); the other has no
/// `tags`, so `coalesce(a.tags, [1, 2])` falls to the `[1, 2]` list **literal** (a **runtime**
/// `EvalCell::List`). The two representations of the equal list must group / dedup together.
fn with_list_db(tag: &str, f: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let w = db.begin_write().unwrap();
    let tags = w.intern_propkey("tags").unwrap();
    w.create_node(
        vec![s.person],
        props(&[(tags, Value::List(vec![Value::Int(1), Value::Int(2)]))]),
    )
    .unwrap();
    w.create_node(vec![s.person], PropMap::new()).unwrap();
    w.commit().unwrap();
    f(db);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn stored_and_runtime_lists_group_together() {
    with_list_db("list-group", |db| {
        let rs = run(
            db,
            "MATCH (a:Person) RETURN coalesce(a.tags, [1, 2]) AS key, count(*) AS c",
        );
        assert_eq!(
            rs.rows.len(),
            1,
            "a stored [1,2] and a runtime [1,2] are the same grouping key"
        );
        assert_eq!(int_at(&rs, 0, 1), 2);
    });
}

#[test]
fn distinct_normalizes_stored_and_runtime_lists() {
    with_list_db("list-distinct", |db| {
        let rs = run(
            db,
            "MATCH (a:Person) RETURN DISTINCT coalesce(a.tags, [1, 2]) AS key",
        );
        assert_eq!(
            rs.rows.len(),
            1,
            "DISTINCT must dedup the stored and runtime [1,2] to one row"
        );
    });
}

// ============================================================================================
// 8. sum overflow is order-independent when a Float is present (aggregate-semantics §4).
// ============================================================================================

#[test]
fn sum_overflow_is_order_independent_with_a_float_present() {
    let big = || EvalCell::Value(Value::Int(i64::MAX));
    let one = || EvalCell::Value(Value::Int(1));
    let half = || EvalCell::Value(Value::Float(0.5));
    let db = DatabaseId(0);
    // A `Float` anywhere in the group makes `sum` a non-erroring `f64` total, whatever the arrival
    // order (the `i64::MAX + 1` int overflow must NOT surface once a float is in the group).
    for inputs in [
        vec![big(), one(), half()],
        vec![half(), big(), one()],
        vec![big(), half(), one()],
    ] {
        match aggregate_over(AggKind::Sum, inputs, db) {
            Ok(EvalCell::Value(Value::Float(_))) => {}
            other => panic!("expected a non-erroring Float sum, got {other:?}"),
        }
    }
    // An all-`Int` group that overflows still errors (no float to promote it).
    assert!(matches!(
        aggregate_over(AggKind::Sum, vec![big(), one()], db),
        Err(TraverseError::Arithmetic(_))
    ));
}

// ============================================================================================
// 9. Aggregate appearing only in ORDER BY (not in RETURN/WITH) — must not silently misgroup.
// ============================================================================================

#[test]
fn aggregate_only_in_order_by_is_unsupported() {
    with_db("agg-in-orderby", |db, _| {
        // An aggregate that appears ONLY in ORDER BY does not turn the projection into an
        // aggregation, so there is no grouped column to order by. It must be surfaced as a deferral,
        // never evaluated as an ordinary function (which falls through to NULL and would silently
        // emit ungrouped rows). Regression for the B1 silent-wrong-results finding.
        let err = run_res(
            db,
            "MATCH (a:Person) RETURN a.city AS city ORDER BY count(*)",
        )
        .expect_err("aggregate only in ORDER BY must not succeed silently");
        assert!(
            matches!(err, grax_query::ExecError::Unsupported(_)),
            "expected Unsupported, got {err:?}"
        );
        // Putting the aggregate in the RETURN body selects the Aggregate branch:
        let rs = run(
            db,
            "MATCH (a:Person) RETURN a.city AS city, count(*) AS c ORDER BY count(*)",
        );
        assert_eq!(
            rs.rows.len(),
            2,
            "grouped by city -> 2 rows, ordered by count"
        );
    });
}

// ============================================================================================
// 10. min/max representation is deterministic; sum/avg skip non-numeric inputs (§4/§5).
// ============================================================================================

#[test]
fn min_max_over_tied_int_and_float_is_order_independent() {
    let db = DatabaseId(0);
    let i = || EvalCell::Value(Value::Int(1));
    let f = || EvalCell::Value(Value::Float(1.0));
    // `1` and `1.0` are total-order-equal, so `min`/`max` could return either representation
    // depending on arrival order (unspecified, ADR-051). Both orders must give the same result type
    // (the exact `Int`), so the answer is stable regardless of scan order.
    for kind in [AggKind::Min, AggKind::Max] {
        for inputs in [vec![i(), f()], vec![f(), i()]] {
            match aggregate_over(kind, inputs, db) {
                Ok(EvalCell::Value(Value::Int(1))) => {}
                other => panic!("{kind:?}: expected a stable Int(1), got {other:?}"),
            }
        }
    }
}

#[test]
fn sum_and_avg_skip_non_numeric_inputs() {
    let db = DatabaseId(0);
    let s = |x: &str| EvalCell::Value(Value::Str(x.into()));
    let n = |x: i64| EvalCell::Value(Value::Int(x));
    // A non-null, non-numeric input is skipped like NULL (spec §4, v1): the string contributes
    // nothing rather than erroring.
    match aggregate_over(AggKind::Sum, vec![s("x"), n(5), s("y")], db) {
        Ok(EvalCell::Value(Value::Int(5))) => {}
        other => panic!("sum must skip non-numeric inputs, got {other:?}"),
    }
    // All-non-numeric reduces to empty -> Int(0).
    match aggregate_over(AggKind::Sum, vec![s("x"), s("y")], db) {
        Ok(EvalCell::Value(Value::Int(0))) => {}
        other => panic!("all-non-numeric sum -> Int(0), got {other:?}"),
    }
    // avg averages only the numeric inputs ((4+6)/2 = 5.0), not divided by the skipped string.
    match aggregate_over(AggKind::Avg, vec![s("x"), n(4), n(6)], db) {
        Ok(EvalCell::Value(Value::Float(v))) if (v - 5.0).abs() < 1e-9 => {}
        other => panic!("avg must average only numerics (=5.0), got {other:?}"),
    }
}

#[test]
fn sum_over_a_string_column_is_zero_end_to_end() {
    with_db("sum-strings", |db, _| {
        // Every `:Person` has a string `name`; summing it skips all four -> Int(0) (spec §4 v1).
        let rs = run(db, "MATCH (a:Person) RETURN sum(a.name) AS s");
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(int_at(&rs, 0, 0), 0);
    });
}

// ============================================================================================
// 11. All-Int sum: a transiently-overflowing partial sum whose true total fits must recover
//     (i128 accumulation), order-independently; a genuinely-unrepresentable total still errors.
// ============================================================================================

#[test]
fn sum_all_int_recovers_from_transient_overflow_order_independently() {
    let db = DatabaseId(0);
    let v = |x: i64| EvalCell::Value(Value::Int(x));
    // `i64::MAX + 1 - 1` transiently exceeds i64 but the true total (`i64::MAX`) fits: every arrival
    // order must yield the exact total, never a spurious (order-dependent) overflow error.
    for inputs in [
        vec![v(i64::MAX), v(-1), v(1)],
        vec![v(i64::MAX), v(1), v(-1)],
        vec![v(1), v(-1), v(i64::MAX)],
    ] {
        match aggregate_over(AggKind::Sum, inputs, db) {
            Ok(EvalCell::Value(Value::Int(s))) if s == i64::MAX => {}
            other => panic!("expected the exact Int(i64::MAX), got {other:?}"),
        }
    }
    // A total that genuinely exceeds i64 still errors (order-independently).
    match aggregate_over(AggKind::Sum, vec![v(i64::MAX), v(i64::MAX)], db) {
        Err(TraverseError::Arithmetic(_)) => {}
        other => panic!("an unrepresentable total must error, got {other:?}"),
    }
}

#[test]
fn min_max_over_signed_zero_is_order_independent() {
    let db = DatabaseId(0);
    let pz = || EvalCell::Value(Value::Float(0.0));
    let nz = || EvalCell::Value(Value::Float(-0.0));
    // `-0.0` and `+0.0` are total-order-equal; the retained representation must be stable across
    // arrival order (the extended tiebreak canonicalizes floats by bits, preferring `+0.0`).
    for kind in [AggKind::Min, AggKind::Max] {
        let a = aggregate_over(kind, vec![pz(), nz()], db).unwrap();
        let b = aggregate_over(kind, vec![nz(), pz()], db).unwrap();
        match (&a, &b) {
            (EvalCell::Value(Value::Float(x)), EvalCell::Value(Value::Float(y))) => {
                assert_eq!(
                    x.to_bits(),
                    y.to_bits(),
                    "{kind:?}: signed-zero result must not depend on order"
                );
                assert_eq!(*x, 0.0);
            }
            _ => panic!("expected floats, got {a:?} / {b:?}"),
        }
    }
}

// ============================================================================================
// 12. Grouping-key regime end-to-end: NULL and NaN keys each collapse to one group (§7); and a
//     breaker's output feeds a downstream expansion with the uniqueness trail reset.
// ============================================================================================

#[test]
fn group_by_a_null_key_forms_one_group() {
    with_db("null-key", |db, _| {
        // No node carries a `missing` property, so every row's grouping key is NULL: NULL == NULL,
        // so all four collapse into one group (not four).
        let rs = run(db, "MATCH (a:Person) RETURN a.missing AS k, count(*) AS c");
        assert_eq!(rs.rows.len(), 1, "NULL keys group together");
        assert_eq!(int_at(&rs, 0, 1), 4);
        assert!(matches!(&rs.rows[0][0], ResultCell::Value(Value::Null)));
    });
}

#[test]
fn group_by_a_nan_key_forms_one_group() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("nan-key").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let score = {
        let w = db.begin_write().unwrap();
        let k = w.intern_propkey("score").unwrap();
        w.commit().unwrap();
        k
    };
    let w = db.begin_write().unwrap();
    w.create_node(vec![s.person], props(&[(score, Value::Float(f64::NAN))]))
        .unwrap();
    w.create_node(vec![s.person], props(&[(score, Value::Float(f64::NAN))]))
        .unwrap();
    w.create_node(vec![s.person], props(&[(score, Value::Float(1.0))]))
        .unwrap();
    w.commit().unwrap();
    // NaN == NaN for grouping (§7): the two NaN rows form ONE group (count 2) and `1.0` its own
    // (count 1) — two groups, never three.
    let rs = run(db, "MATCH (a:Person) RETURN a.score AS k, count(*) AS c");
    assert_eq!(rs.rows.len(), 2, "NaN keys group together -> 2 groups");
    let mut counts: Vec<i64> = (0..rs.rows.len()).map(|r| int_at(&rs, r, 1)).collect();
    counts.sort_unstable();
    assert_eq!(counts, vec![1, 2]);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn breaker_output_feeds_a_downstream_expansion() {
    with_db("breaker-expand", |db, _| {
        // A `Sort` breaker (WITH ... ORDER BY) whose output then drives a fresh MATCH expansion.
        // The per-segment relationship-uniqueness trail must reset across the WITH boundary after the
        // breaker, so every KNOWS edge of the Alice->Bob->Carol->Dave chain is traversable again.
        let rs = run(
            db,
            "MATCH (a:Person) WITH a ORDER BY a.age MATCH (a)-[:KNOWS]->(b) RETURN a.name AS an, b.name AS bn",
        );
        let mut pairs: Vec<(String, String)> = (0..rs.rows.len())
            .map(|r| (str_at(&rs, r, 0), str_at(&rs, r, 1)))
            .collect();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![
                ("Alice".to_string(), "Bob".to_string()),
                ("Bob".to_string(), "Carol".to_string()),
                ("Carol".to_string(), "Dave".to_string()),
            ]
        );
    });
}

#[test]
fn group_by_int_and_float_equal_values_collapse_to_one_group() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("int-float-key").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let s = schema(db);
    let val = {
        let w = db.begin_write().unwrap();
        let k = w.intern_propkey("val").unwrap();
        w.commit().unwrap();
        k
    };
    let w = db.begin_write().unwrap();
    w.create_node(vec![s.person], props(&[(val, Value::Int(1))]))
        .unwrap();
    w.create_node(vec![s.person], props(&[(val, Value::Float(1.0))]))
        .unwrap();
    w.commit().unwrap();
    // `1` (Int) and `1.0` (Float) are the same grouping key (§7: `1 ≡ 1.0`), so the two rows collapse
    // into ONE group of 2 — not two groups.
    let rs = run(db, "MATCH (a:Person) RETURN a.val AS k, count(*) AS c");
    assert_eq!(rs.rows.len(), 1, "Int(1) and Float(1.0) group together");
    assert_eq!(int_at(&rs, 0, 1), 2);
    drop(borrowed);
    owned.close().unwrap();
}
