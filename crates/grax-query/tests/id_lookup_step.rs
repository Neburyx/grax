//! The lookup of nodes by id as a plan step. Each test puts the walk order in by hand, whatever
//! the optimizer would choose, and then lowers, explains, executes and profiles the plan.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, NodeId, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile, lower_physical, lower_statement, parse_statement,
    push_down_filters, render_plan, select_seed_and_order, walk_may_start_by_id, BoundStatement,
    ExecError, LogicalParsedStatement, LogicalPlan, LogicalStatement, PatternGraphPlan,
    PhysicalParsedStatement, PlanNode, PlanStep, ProfileOutcome, ResultSet, SeedKind, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

type Scopes = Vec<BTreeMap<String, Slot>>;

/// Three nodes, `a` and `b` people and `c` a company, with `a` and `c` each knowing `b`, and `b`
/// knowing `c`.
fn graph() -> (OwnedTemporaryDatabase<Database>, [NodeId; 3]) {
    let target = TemporaryDatabaseTarget::reserve("id-step").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let w = owned.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let company = w.intern_label("Company").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let nodes = [("a", person), ("b", person), ("c", company)].map(|(value, label)| {
        let props: PropMap = [(name, Value::Str(value.into()))].into_iter().collect();
        w.create_node(vec![label], props).unwrap()
    });
    let [a, b, c] = nodes;
    for (from, to) in [(a, b), (c, b), (b, c)] {
        w.create_edge(from, to, knows, PropMap::new()).unwrap();
    }
    w.commit().unwrap();
    (owned, nodes)
}

fn optimized(db: &Database, src: &str) -> (LogicalParsedStatement, Scopes) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Scopes, Vec<BTreeSet<Slot>>) = match &bound.statement {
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
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index).unwrap();
    (seeded, scopes)
}

/// The pattern of a statement with one part.
fn pattern(stmt: &mut LogicalParsedStatement) -> &mut PatternGraphPlan {
    let LogicalStatement::Query(query) = &mut stmt.statement else {
        panic!("a query");
    };
    let mut plan = &mut query.segments[0];
    loop {
        match plan {
            LogicalPlan::PatternScan(graph) => return graph,
            LogicalPlan::Projection { input, .. } | LogicalPlan::Selection { input, .. } => {
                plan = input
            }
            other => panic!("no pattern below {other:?}"),
        }
    }
}

/// The plan whose walk starts at `start`, found by its id, and follows the first `hops` written
/// relationships.
fn planned(
    db: &Database,
    src: &str,
    start: &str,
    hops: usize,
) -> (PhysicalParsedStatement, Scopes) {
    let (mut logical, scopes) = optimized(db, src);
    let slot = scopes[0][start];
    let by_id = PlanStep::Seed {
        slot,
        kind: SeedKind::ById,
    };
    let walk = (0..hops).map(|rel_index| PlanStep::Expand { rel_index });
    pattern(&mut logical).order = std::iter::once(by_id).chain(walk).collect();
    let view = db.snapshot_read().unwrap();
    (lower_physical(logical, &PropIndex::new(&view)), scopes)
}

fn run(
    db: &Database,
    plan: &(PhysicalParsedStatement, Scopes),
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let governor = MemoryGovernor::new(1 << 20);
    execute(
        &plan.0,
        &plan.1,
        &topology,
        &catalog,
        params,
        db.database_id(),
        &governor,
        Caps::default(),
    )
}

/// The first column, sorted: row order is unspecified without `ORDER BY`.
fn names(result: &ResultSet) -> Vec<String> {
    let mut names: Vec<String> = result
        .rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(Value::Str(name)) => name.clone(),
            other => panic!("expected a name, got {other:?}"),
        })
        .collect();
    names.sort();
    names
}

fn lookup(node: &PlanNode) -> Option<&PlanNode> {
    if node.name == "NodeByIdSeek" {
        return Some(node);
    }
    node.children.iter().find_map(lookup)
}

fn id(node: NodeId) -> Value {
    Value::Int(node.get() as i64)
}

fn params<const N: usize>(pairs: [(&str, Value); N]) -> HashMap<String, Value> {
    pairs.map(|(name, value)| (name.to_owned(), value)).into()
}

#[test]
fn the_step_shows_its_sources_and_keeps_the_other_conditions_as_checks() {
    let (owned, _) = graph();
    let src = "MATCH (n:Person {name: 'b'}) WHERE id(n) IN [1, $x] AND n.name <> 'z' \
               AND $y = id(n) RETURN n.name";
    let (plan, _) = planned(owned.handle(), src, "n", 0);
    let document = render_plan(&plan);
    let node = lookup(&document.segments[0]).expect("a lookup");
    let arg = |key: &str| {
        let found = node.args.iter().find(|arg| arg.0 == key);
        found.unwrap_or_else(|| panic!("no {key}")).1.as_str()
    };
    assert_eq!(
        arg("ids"),
        "[In(Items([Literal(Int(1)), Parameter(\"x\")])), Equals(Parameter(\"y\"))]"
    );
    assert_eq!(arg("residual_labels").matches("LabelId").count(), 1);
    assert!(arg("prop_filters").contains("Str(\"b\")"));
    assert!(arg("pushed_where").contains("Ne"));
    assert!(!arg("pushed_where").contains("Parameter"));
    assert!(node.children.is_empty());
}

#[test]
fn a_lookup_binds_what_the_conditions_allow_and_the_other_checks_pass() {
    let (owned, [a, b, c]) = graph();
    let db = owned.handle();
    let values = params([
        ("all", Value::List(vec![id(c), id(b), id(a), id(b)])),
        ("a", id(a)),
        ("b", id(b)),
        ("text", Value::Str("1".into())),
        ("none", Value::Null),
    ]);
    let written = format!("id(n) IN [{}, $b, $none]", a.get());
    for (condition, want) in [
        ("id(n) = $a", vec!["a"]),
        ("id(n) IN $all", vec!["a", "b", "c"]),
        (written.as_str(), vec!["a", "b"]),
        ("id(n) IN $all AND $b = id(n)", vec!["b"]),
        ("id(n) = $a AND id(n) = $b", vec![]),
        ("id(n) IN $all AND n.name <> 'a'", vec!["b", "c"]),
        ("id(n) = $text", vec![]),
        ("id(n) = $none", vec![]),
        ("id(n) IN $a", vec![]),
    ] {
        let src = format!("MATCH (n) WHERE {condition} RETURN n.name");
        let result = run(db, &planned(db, &src, "n", 0), &values).expect(condition);
        assert_eq!(names(&result), want, "{condition}");
    }

    // The label and the inline property are checked on what was found.
    for src in [
        "MATCH (n:Person) WHERE id(n) IN $all RETURN n.name",
        "MATCH (n {name: 'b'}) WHERE id(n) IN $all RETURN n.name",
    ] {
        let result = run(db, &planned(db, src, "n", 0), &values).expect(src);
        let want = if src.contains("Person") {
            vec!["a", "b"]
        } else {
            vec!["b"]
        };
        assert_eq!(names(&result), want, "{src}");
    }
}

#[test]
fn a_walk_goes_on_from_the_node_found() {
    let (owned, [_, b, _]) = graph();
    let db = owned.handle();
    // Starts at the second written node and follows the relationship backwards.
    let src = "MATCH (x)-[:KNOWS]->(y) WHERE id(y) = $b RETURN x.name";
    let plan = planned(db, src, "y", 1);
    let values = params([("b", id(b))]);
    assert_eq!(names(&run(db, &plan, &values).unwrap()), ["a", "c"]);
}

#[test]
fn a_parameter_only_the_lookup_reads_must_be_given() {
    let (owned, _) = graph();
    let db = owned.handle();
    for condition in ["id(n) = $x", "id(n) IN $x", "id(n) IN [1, $x]"] {
        let src = format!("MATCH (n) WHERE {condition} RETURN n.name");
        let ended = run(db, &planned(db, &src, "n", 0), &HashMap::new());
        assert!(
            matches!(&ended, Err(ExecError::UnknownParameter(name)) if name == "x"),
            "{condition}: {ended:?}"
        );
    }
}

#[test]
fn profile_counts_the_ids_looked_up_and_the_rows_passed_on() {
    let (owned, [a, b, c]) = graph();
    let db = owned.handle();
    let src = "MATCH (n) WHERE id(n) IN $ids RETURN n.name";
    let plan = planned(db, src, "n", 0);
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let governor = MemoryGovernor::new(1 << 20);
    let ids = Value::List(vec![id(a), id(b), id(c), id(a), Value::Int(999)]);
    let outcome = execute_profile(
        &plan.0,
        &plan.1,
        &topology,
        &catalog,
        &params([("ids", ids)]),
        db.database_id(),
        &governor,
        Caps::default(),
    );
    let ProfileOutcome::Complete { result, plan } = outcome else {
        panic!("the statement completes");
    };
    assert_eq!(names(&result), ["a", "b", "c"]);
    let mut node = &plan.segments[0];
    while node.name != "NodeByIdSeek" {
        node = &node.children[0];
    }
    assert_eq!(
        (node.work, node.rows),
        (4, 3),
        "999 is looked up and not found"
    );
}

#[test]
fn a_walk_may_start_by_id_unless_a_value_is_read_while_walking_or_two_ranges_are_given() {
    let (owned, _) = graph();
    let db = owned.handle();
    for (src, may) in [
        ("MATCH (n) RETURN n", true),
        (
            "MATCH (a {name: 'a'})-[:KNOWS]->(b {name: $x}) RETURN a",
            true,
        ),
        ("MATCH (a)-[:KNOWS*1..2]->(b)-[:KNOWS]->(c) RETURN a", true),
        (
            "MATCH (a)-[:KNOWS*1..2]->(b)-[:KNOWS*]->(c) RETURN a",
            false,
        ),
        // The binder makes a `WHERE` condition of this one, checked above the walk.
        ("MATCH (a)-[:KNOWS]->(b {name: a.name}) RETURN a", true),
        // A range's value stays on it and is checked while walking.
        (
            "MATCH (a)-[:KNOWS*1..2 {name: a.name}]->(b) RETURN a",
            false,
        ),
    ] {
        let (mut logical, _) = optimized(db, src);
        assert_eq!(walk_may_start_by_id(pattern(&mut logical)), may, "{src}");
    }
}
