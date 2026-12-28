//! An aggregation whose keys are one expanded node's properties folds its rows by node first. Its
//! rows, their order and the key values they show must be those of folding by key.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, PropMap, Value};
use grax_query::{
    execute, parse_statement, prepare_statement, render_plan, Caps, ExecError, PhysicalPlan,
    PhysicalStatement, PlanNode, PreparedStatement,
};
use grax_storage::{Catalog, Database, RefCatalog};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

/// Folds every aggregation of the statement by key, as if preparation had marked none.
fn unmark(prepared: &mut PreparedStatement) {
    fn walk(plan: &mut PhysicalPlan) {
        match plan {
            PhysicalPlan::Aggregate { input, by_node, .. } => {
                *by_node = None;
                walk(input);
            }
            PhysicalPlan::Selection { input, .. }
            | PhysicalPlan::Projection { input, .. }
            | PhysicalPlan::OrderBy { input, .. }
            | PhysicalPlan::Skip { input, .. }
            | PhysicalPlan::Limit { input, .. } => walk(input),
            _ => {}
        }
    }
    if let PhysicalStatement::Query(query) = &mut prepared.physical.statement {
        query.segments.iter_mut().for_each(walk);
    }
}

/// The rows of `src` in the order they came, and whether its plan says it groups by node.
fn run(db: &Database, src: &str, by_key: bool) -> (Vec<String>, bool) {
    try_run(db, src, by_key).unwrap()
}

fn try_run(db: &Database, src: &str, by_key: bool) -> Result<(Vec<String>, bool), ExecError> {
    let parsed = parse_statement(src).unwrap();
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let mut prepared = prepare_statement(&parsed, topology.read()).unwrap();
    if by_key {
        unmark(&mut prepared);
    }
    let marked = render_plan(&prepared.physical)
        .to_string()
        .contains("grouped_by");
    let catalog = RefCatalog::new(topology.read());
    let governor = MemoryGovernor::new(1 << 24);
    let result = execute(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &governor,
        Caps::default(),
    )?;
    assert_eq!(governor.in_use(), 0, "{src}");
    let rows = result.rows.iter().map(|row| format!("{row:?}")).collect();
    Ok((rows, marked))
}

/// 300 `:T` nodes, each with relationships to some of 30 `:G` nodes, several of which share a
/// `name` under equality: `1` and `1.0`, two `NaN`s, and two without one.
fn graph() -> (OwnedTemporaryDatabase<Database>, TemporaryCleanupAuthority) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("by-node").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let write = owned.handle().begin_write().unwrap();
    let t = write.intern_label("T").unwrap();
    let g = write.intern_label("G").unwrap();
    let r = write.intern_reltype("R").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let kind = write.intern_propkey("kind").unwrap();
    let v = write.intern_propkey("v").unwrap();
    let names = [
        Some(Value::Int(1)),
        Some(Value::Float(1.0)),
        Some(Value::Float(f64::NAN)),
        None,
        Some(Value::Str("a".into())),
        Some(Value::Float(2.5)),
        Some(Value::Float(-0.0)),
        Some(Value::Int(0)),
    ];
    // More `:G` than `:T`, so that the statements start at `:T` and reach `:G` by expanding.
    for _ in 0..400 {
        write.create_node(vec![g], PropMap::new()).unwrap();
    }
    let genres: Vec<_> = (0..30)
        .map(|i| {
            let mut props = PropMap::from([(kind, Value::Int(i % 3))]);
            if let Some(value) = names.get(i as usize % 11).cloned().flatten() {
                props.insert(name, value);
            }
            write.create_node(vec![g], props).unwrap()
        })
        .collect();
    let values = [
        Value::Int(3),
        Value::Float(3.0),
        Value::Float(f64::NAN),
        Value::Str("z".into()),
        Value::Int(-4),
        Value::Bool(true),
        // Halves and quarters add exactly in any order.
        Value::Float(0.25),
    ];
    for i in 0..300usize {
        let mut props = PropMap::new();
        if i % 9 != 0 {
            props.insert(v, values[i % values.len()].clone());
        }
        let from = write.create_node(vec![t], props).unwrap();
        for k in 0..1 + i % 4 {
            let to = genres[(i * 13 + k * 7) % genres.len()];
            write.create_edge(from, to, r, PropMap::new()).unwrap();
        }
    }
    write.commit().unwrap();
    (owned, authority)
}

#[test]
fn every_aggregate_gives_the_same_rows_grouped_by_node_or_by_key() {
    let (owned, _authority) = graph();
    let db = owned.handle();
    let pattern = "MATCH (t:T)-[:R]->(g:G)";
    let cases = [
        ("g.name, count(*)", true),
        ("g.name, count(t.v)", true),
        ("g.name, min(t.v)", true),
        ("g.name, max(t.v)", true),
        ("g.name, g.kind, count(*), min(t.v), max(t.v)", true),
        ("g.name", false),
        ("g.name, sum(t.v)", true),
        ("g.name, avg(t.v)", true),
        ("g.name, collect(t.v)", false),
        ("g.name, t.v, count(*)", false),
        ("g, count(*)", false),
        ("count(*)", false),
    ];
    for (items, by_node) in cases {
        let src = format!("{pattern} RETURN {items}");
        let (rows, marked) = run(db, &src, false);
        let (by_key, _) = run(db, &src, true);
        // A projection with no aggregate is not an aggregation at all.
        assert_eq!(marked, by_node, "{src}");
        assert!(!rows.is_empty(), "{src}");
        assert_eq!(rows, by_key, "{src}");
    }
    let carried = format!(
        "{pattern} WITH g.name AS name, count(*) AS n WHERE n > 1 RETURN name, n ORDER BY n, name"
    );
    let (rows, marked) = run(db, &carried, false);
    assert!(marked);
    assert_eq!(rows, run(db, &carried, true).0);
}

#[test]
fn only_an_expanded_node_in_a_reading_statement_is_marked() {
    let (owned, _authority) = graph();
    let db = owned.handle();
    let marked = |src: &str| {
        let parsed = parse_statement(src).unwrap();
        let read = db.snapshot_read().unwrap();
        let prepared = prepare_statement(&parsed, &read).unwrap();
        render_plan(&prepared.physical)
            .to_string()
            .contains("grouped_by")
    };
    assert!(marked("MATCH (t:T)-[:R]->(g:G) RETURN g.name, count(*)"));
    assert!(!marked("MATCH (g:G) RETURN g.name, count(*)"));
    assert!(!marked(
        "MATCH (t:T)-[:R]->(g:G) WITH g.name AS name, count(*) AS n CREATE (:S {n: n})"
    ));
}

/// An `Int` `sum` is checked on its total alone, so neither a part that leaves `i64` nor a running
/// sum that would have is an error, and a total that leaves it is one, grouped either way.
#[test]
fn an_int_sum_overflows_by_node_exactly_when_it_does_by_key() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("by-node-sum").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let t = write.intern_label("T").unwrap();
    let g = write.intern_label("G").unwrap();
    let r = write.intern_reltype("R").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let v = write.intern_propkey("v").unwrap();
    let genre = |key: &str| {
        let props = PropMap::from([(name, Value::Str(key.into()))]);
        write.create_node(vec![g], props).unwrap()
    };
    for _ in 0..50 {
        write.create_node(vec![g], PropMap::new()).unwrap();
    }
    // Two nodes named "fits": one alone is above `i64::MAX`, the other brings the total back.
    let (high, low, over) = (genre("fits"), genre("fits"), genre("over"));
    for (to, value) in [
        (high, i64::MAX),
        (low, -5),
        (high, 3),
        (low, -5),
        (over, i64::MAX),
    ] {
        let props = PropMap::from([(v, Value::Int(value))]);
        let from = write.create_node(vec![t], props).unwrap();
        write.create_edge(from, to, r, PropMap::new()).unwrap();
    }
    write.commit().unwrap();

    let fits = "MATCH (t:T)-[:R]->(g:G) WHERE g.name = 'fits' RETURN g.name, sum(t.v), avg(t.v)";
    let (rows, marked) = run(db, fits, false);
    assert!(marked);
    assert_eq!(rows, run(db, fits, true).0);
    assert!(rows[0].contains(&(i64::MAX - 7).to_string()), "{rows:?}");

    let write = db.begin_write().unwrap();
    let from = write
        .create_node(vec![t], PropMap::from([(v, Value::Int(1))]))
        .unwrap();
    write.create_edge(from, over, r, PropMap::new()).unwrap();
    write.commit().unwrap();
    for by_key in [false, true] {
        let error = try_run(
            db,
            "MATCH (t:T)-[:R]->(g:G) RETURN g.name, sum(t.v)",
            by_key,
        )
        .unwrap_err();
        assert!(format!("{error:?}").contains("sum"), "{error:?}");
    }
}

/// Where the few `:G` only group the rows and each `:T` is read, a statement starts at the many `:T`
/// and groups by node, with the rows it had from `:G`.
#[test]
fn a_statement_starts_at_the_many_end_where_the_few_end_is_only_a_group_key() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("by-node-start").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let write = owned.handle().begin_write().unwrap();
    let t = write.intern_label("T").unwrap();
    let g = write.intern_label("G").unwrap();
    let r = write.intern_reltype("R").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let v = write.intern_propkey("v").unwrap();
    let genres: Vec<_> = (0..40)
        .map(|i| {
            let props = PropMap::from([(name, Value::Int(i % 30))]);
            write.create_node(vec![g], props).unwrap()
        })
        .collect();
    for i in 0..400usize {
        let props = PropMap::from([(v, Value::Int(i as i64 % 11))]);
        let from = write.create_node(vec![t], props).unwrap();
        for k in 0..3 {
            let to = genres[(i * 13 + k * 7) % genres.len()];
            write.create_edge(from, to, r, PropMap::new()).unwrap();
        }
    }
    write.commit().unwrap();
    let db = owned.handle();

    let pattern = "MATCH (t:T)-[:R]->(g:G)";
    let sorted = |src: &str| {
        let (mut rows, _) = run(db, src, false);
        rows.sort();
        rows
    };
    let grouped = format!("{pattern} RETURN g.name, avg(t.v)");
    assert_eq!(start(db, &grouped), format!("{t:?}"));
    let rows = sorted(&grouped);
    assert_eq!(rows.len(), 30);
    // Behind a `WITH` nothing is grouped by node, and the statement starts at `:G`.
    let carried = format!("{pattern} WITH g, t RETURN g.name, avg(t.v)");
    assert_eq!(start(db, &carried), format!("{g:?}"));
    assert_eq!(rows, sorted(&carried));
    // Nothing of `:T` is read, or `:G` is read for every row: the start stays.
    for items in [
        "g.name, count(t)",
        "g.name, max(id(t))",
        "g.name, collect(t.v)",
    ] {
        let src = format!("{pattern} RETURN {items}");
        assert_eq!(start(db, &src), format!("{g:?}"), "{items}");
    }
}

/// The label whose scan `src`'s pattern starts with, as the plan shows it.
fn start(db: &Database, src: &str) -> String {
    fn scanned(node: &PlanNode) -> Option<&str> {
        match node.children.as_slice() {
            [] => node
                .args
                .iter()
                .find_map(|(key, value)| (key == "label").then_some(value.as_str())),
            children => children.iter().find_map(scanned),
        }
    }
    let parsed = parse_statement(src).unwrap();
    let read = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parsed, &read).unwrap();
    let plan = render_plan(&prepared.physical);
    let label = plan.segments.iter().find_map(scanned);
    label.expect("a label scan").to_owned()
}

/// `few` `:G` nodes and `many` `:T` nodes with three `:R` to them and `elsewhere` more to nodes of
/// neither label.
fn few_and_many(
    few: usize,
    many: usize,
    elsewhere: usize,
) -> (OwnedTemporaryDatabase<Database>, TemporaryCleanupAuthority) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("few-many").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let write = owned.handle().begin_write().unwrap();
    let t = write.intern_label("T").unwrap();
    let g = write.intern_label("G").unwrap();
    let r = write.intern_reltype("R").unwrap();
    write.intern_propkey("name").unwrap();
    write.intern_propkey("v").unwrap();
    let ends: Vec<_> = (0..few)
        .map(|_| write.create_node(vec![g], PropMap::new()).unwrap())
        .collect();
    let other = write.create_node(Vec::new(), PropMap::new()).unwrap();
    for i in 0..many {
        let from = write.create_node(vec![t], PropMap::new()).unwrap();
        for k in 0..3 {
            let to = ends[(i * 13 + k * 7) % ends.len()];
            write.create_edge(from, to, r, PropMap::new()).unwrap();
        }
        for _ in 0..elsewhere {
            write.create_edge(from, other, r, PropMap::new()).unwrap();
        }
    }
    write.commit().unwrap();
    (owned, authority)
}

/// A grouping moves the start only from a label counted whole, and the relationships that miss its
/// bitmap count against the move.
#[test]
fn a_grouping_leaves_the_start_of_a_large_label_and_of_one_holding_little_of_the_type() {
    let src = "MATCH (t:T)-[:R]->(g:G) RETURN g.name, avg(t.v)";
    for (few, many, elsewhere, moves) in [
        (40, 400, 0, true),
        (40, 400, 2, false),
        (1100, 1200, 0, false),
    ] {
        let (owned, _authority) = few_and_many(few, many, elsewhere);
        let db = owned.handle();
        let catalog = db.catalog().unwrap();
        let name = if moves { "T" } else { "G" };
        let label = format!("{:?}", catalog.label_id(name).unwrap().unwrap());
        assert_eq!(start(db, src), label, "{few} {many} {elsewhere}");
    }
}

/// Counted from both ends, the label's own relationships can come to more than the type holds, so
/// an undirected one stays where it started.
#[test]
fn a_grouping_does_not_move_the_start_over_an_undirected_relationship() {
    let (owned, _authority) = few_and_many(40, 400, 0);
    let db = owned.handle();
    let catalog = db.catalog().unwrap();
    let g = format!("{:?}", catalog.label_id("G").unwrap().unwrap());
    let src = "MATCH (t:T)-[:R]-(g:G) RETURN g.name, avg(t.v)";
    assert_eq!(start(db, src), g);
}
