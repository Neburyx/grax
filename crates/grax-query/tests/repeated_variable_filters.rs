//! A `WHERE` conjunct on a variable the pattern names more than once is held once. The rows each
//! statement returns, and the rows and work of every operator, are recorded here as they were when
//! each occurrence held its own copy, under both the cost-based and the naive planner. The one
//! change since: a seek whose entry answers its condition does not count a second unit of work
//! for testing it.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, PropMap, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, dispatch_statement, execute_dispatched_statement, execute_profile,
    lower_physical, lower_statement, parse_statement, push_down_filters,
    select_naive_seed_and_order, select_seed_and_order, BoundStatement, ProfileOutcome,
    ProfiledNode, QueryLogCtx, Slot,
};
use grax_storage::{Database, IndexJobId, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

/// Four `:P` nodes in a small cyclic graph. `a` is indexed, `b` holds the same values and is not.
fn seed(db: &Database) {
    let w = db.begin_write().unwrap();
    let p = w.intern_label("P").unwrap();
    let k = w.intern_reltype("K").unwrap();
    let a = w.intern_propkey("a").unwrap();
    let b = w.intern_propkey("b").unwrap();
    let age = w.intern_propkey("age").unwrap();
    w.commit().unwrap();

    let nodes: Vec<_> = [(1, 30), (2, 20), (2, 50), (3, 0)]
        .iter()
        .map(|&(value, years)| {
            let props: PropMap = [
                (a, Value::Int(value)),
                (b, Value::Int(value)),
                (age, Value::Int(years)),
            ]
            .into_iter()
            .collect();
            db.create_node(vec![p], props).unwrap()
        })
        .collect();
    for (from, to) in [(0, 1), (1, 0), (0, 0), (1, 2), (2, 0), (2, 3), (3, 1)] {
        db.create_edge(nodes[from], nodes[to], k, PropMap::new())
            .unwrap();
    }

    let ddl = "CREATE INDEX ON :P(a)";
    let dispatched = dispatch_statement(db, ddl).unwrap();
    let governor = MemoryGovernor::new(1 << 20);
    execute_dispatched_statement(
        ddl,
        dispatched,
        &HashMap::new(),
        &governor,
        Caps::default(),
        QueryLogCtx::default(),
    )
    .unwrap();
    // The first job id is the backfill just registered.
    for job in 0..2 {
        for _ in 0..4 {
            let _ = db.run_index_job_segment(IndexJobId(job), 100);
        }
    }
}

fn operators(node: &ProfiledNode, out: &mut String) {
    out.push_str(&format!(" {}:{}/{}", node.name, node.rows, node.work));
    for child in &node.children {
        operators(child, out);
    }
}

/// The sorted rows, then every operator as `name:rows/work`.
fn measure(db: &Database, src: &str, cost_based: bool) -> String {
    let parsed = parse_statement(src).unwrap();
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).unwrap();
    let logical = lower_statement(&bound);
    let BoundStatement::Query(query) = &bound.statement else {
        panic!("a query")
    };
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) = query
        .segments
        .iter()
        .map(|s| (s.scope.clone(), s.carried.clone()))
        .unzip();
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let index = PropIndex::new(&view);
    let seeded = if cost_based {
        let stats = StoreGraphStats::new(&view);
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).unwrap()
    } else {
        select_naive_seed_and_order(pushed, &carried)
    };
    let physical = lower_physical(seeded, &index);

    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let outcome = execute_profile(
        &physical,
        &scopes,
        &topology,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    );
    let ProfileOutcome::Complete { result, plan } = outcome else {
        panic!("{src}: {outcome:?}")
    };
    let mut rows: Vec<String> = result.rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    let mut out = rows.join(";").replace("Value(Int(", "").replace("))", "");
    out.push_str(" |");
    for segment in &plan.segments {
        operators(segment, &mut out);
    }
    out
}

const CASES: &[&str] = &[
    // The condition can use the index.
    "MATCH (n:P)-[:K]->(m) WHERE n.a = 2 MATCH (n)-[:K]->(o) WHERE n.age > 25 RETURN m.a, o.a",
    // It cannot.
    "MATCH (n:P)-[:K]->(m) WHERE n.b = 2 MATCH (n)-[:K]->(o) WHERE n.age > 25 RETURN m.a, o.a",
    // The variable arrives through WITH.
    "MATCH (n:P) WHERE n.a = 2 WITH n MATCH (n)-[:K]->(m) WHERE n.age > 25 \
     MATCH (n)-[:K]->(o) WHERE n.b = 2 RETURN m.a, o.a",
    // Named first in a comma path, and again in a later MATCH, with and without the index.
    "MATCH (x:P)-[:K]->(y), (x)-[:K]->(n:P) MATCH (n)-[:K]->(z) WHERE n.a = 1 \
     RETURN x.a, y.a, z.a",
    "MATCH (x:P)-[:K]->(y), (x)-[:K]->(n:P) MATCH (n)-[:K]->(z) WHERE n.b = 1 \
     RETURN x.a, y.a, z.a",
    // A later hop closes on the variable.
    "MATCH (n:P)-[:K]->(m) WHERE n.a = 1 MATCH (m)-[:K]->(n) WHERE n.age > 0 RETURN n.a, m.a",
];

#[test]
fn rows_and_work_are_those_of_a_copy_on_every_occurrence() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("repeated-variable").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    seed(db);

    let measured: Vec<[String; 2]> = CASES
        .iter()
        .map(|src| [measure(db, src, true), measure(db, src, false)])
        .collect();
    assert_eq!(measured, RECORDED, "{measured:#?}");

    drop(borrowed);
    owned.close().unwrap();
}

/// For each case: cost-based, then naive.
const RECORDED: &[[&str; 2]] = &[
    [
        "[1, 1];[1, 3];[3, 1];[3, 3] | Projection:4/0 Expand:4/4 Expand:2/2 IndexSeekScan:1/4",
        "[1, 1];[1, 3];[3, 1];[3, 3] | Projection:4/0 Expand:4/4 Expand:2/2 LabelScan:1/8",
    ],
    [
        "[1, 1];[1, 3];[3, 1];[3, 3] | Projection:4/0 Expand:4/4 Expand:2/2 LabelScan:1/8",
        "[1, 1];[1, 3];[3, 1];[3, 3] | Projection:4/0 Expand:4/4 Expand:2/2 LabelScan:1/8",
    ],
    [
        "[1, 1];[1, 3];[3, 1];[3, 3] | Projection:0/0 IndexSeekScan:2/2 Projection:4/0 Expand:4/4 Expand:2/2 ResidualFilter:1/2 Unit:2/0",
        "[1, 1];[1, 3];[3, 1];[3, 3] | Projection:0/0 LabelScan:2/8 Projection:4/0 Expand:4/4 Expand:2/2 ResidualFilter:1/2 Unit:2/0",
    ],
    [
        "[1, 2, 1];[1, 2, 2];[2, 2, 1];[2, 2, 2];[2, 3, 1];[2, 3, 2] | Projection:6/0 Expand:6/6 Expand:3/6 Expand:3/6 IndexSeekScan:1/1",
        "[1, 2, 1];[1, 2, 2];[2, 2, 1];[2, 2, 2];[2, 3, 1];[2, 3, 2] | Projection:6/0 Expand:6/6 Expand:3/19 Expand:7/7 LabelScan:4/4",
    ],
    [
        "[1, 2, 1];[1, 2, 2];[2, 2, 1];[2, 2, 2];[2, 3, 1];[2, 3, 2] | Projection:6/0 Expand:6/6 Expand:3/19 Expand:7/7 LabelScan:4/4",
        "[1, 2, 1];[1, 2, 2];[2, 2, 1];[2, 2, 2];[2, 3, 1];[2, 3, 2] | Projection:6/0 Expand:6/6 Expand:3/19 Expand:7/7 LabelScan:4/4",
    ],
    [
        "[1, 1];[1, 2] | Projection:2/0 ExpandInto:2/4 Expand:2/2 IndexSeekScan:1/2",
        "[1, 1];[1, 2] | Projection:2/0 ExpandInto:2/4 Expand:2/2 LabelScan:1/8",
    ],
];
