//! What the selected engine answers to a set of statements, compared with the recorded
//! references, one test per row.
//!
//! A statement's rows are compared as a sequence when its final `RETURN` has `ORDER BY`, and as a
//! sorted multiset otherwise. Every `ORDER BY` here ends on a unique key.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use grax_core::{MemoryGovernor, PropMap, ResultCell, StatementFailure, StatementOutcome, Value};
use grax_query::{execute_statement, Caps, QueryLogCtx};
use grax_storage::{Catalog, Database, IndexJobId, SegmentOutcome, StorageError};
use grax_testkit::reference::{self, render_value, Fixture, Refusal, REFERENCE_DIR};
use grax_testkit::TemporaryDatabaseTarget;

const TARGET: &str = env!("CARGO_CRATE_NAME");

/// The scores are binary fractions, so a float sum does not depend on the order of addition.
const SOCIAL: &str = "CREATE \
    (ada:Person {name: 'Ada', age: 36, city: 'Oslo', score: 1.5}), \
    (bob:Person {name: 'Bob', age: 41, city: 'Rome', score: -0.5}), \
    (cat:Person {name: 'Cat', age: 29, city: 'Oslo', score: 2.25}), \
    (dan:Person {name: 'Dan', age: 41, city: 'Lima', score: 0.125}), \
    (eve:Person {name: 'Eve', city: 'Rome'}), \
    (alan:Person {name: 'Alan', age: 52, city: 'Oslo', score: 4.0}), \
    (acme:Company {name: 'Acme'}), \
    (globex:Company {name: 'Globex'}), \
    (ada)-[:KNOWS {since: 2019}]->(bob), \
    (bob)-[:KNOWS {since: 2020}]->(cat), \
    (cat)-[:KNOWS {since: 2021}]->(dan), \
    (dan)-[:KNOWS {since: 2018}]->(ada), \
    (ada)-[:KNOWS {since: 2022}]->(cat), \
    (eve)-[:KNOWS {since: 2017}]->(ada), \
    (alan)-[:KNOWS {since: 2016}]->(alan), \
    (ada)-[:WORKS_AT]->(acme), \
    (bob)-[:WORKS_AT]->(acme), \
    (cat)-[:WORKS_AT]->(globex)";

macro_rules! rows {
    ($($row:ident: $test:ident;)*) => {$(
        #[test]
        fn $test() {
            reference::check_row("queries", stringify!($row), TARGET, None, &$row());
        }
    )*};
}

rows! {
    label_scan: label_scan_matches_reference;
    property_filter: property_filter_matches_reference;
    index_equality: index_equality_matches_reference;
    index_range: index_range_matches_reference;
    starts_with: starts_with_matches_reference;
    outgoing_expand: outgoing_expand_matches_reference;
    incoming_expand: incoming_expand_matches_reference;
    undirected_expand: undirected_expand_matches_reference;
    variable_length: variable_length_matches_reference;
    grouped_count: grouped_count_matches_reference;
    sum_avg: sum_avg_matches_reference;
    min_max_collect: min_max_collect_matches_reference;
    order_skip_limit: order_skip_limit_matches_reference;
    distinct: distinct_matches_reference;
    with_pipeline: with_pipeline_matches_reference;
    unwind: unwind_matches_reference;
    parameters: parameters_matches_reference;
    create_then_read: create_then_read_matches_reference;
    set_remove_then_read: set_remove_then_read_matches_reference;
    delete_detach_then_read: delete_detach_then_read_matches_reference;
    order_by_mixed: order_by_mixed_matches_reference;
}

// ---- running statements ----

/// One database and the reference lines of the statements run against it.
struct Session {
    db: Database,
    target: TemporaryDatabaseTarget,
    lines: Vec<String>,
}

impl Session {
    fn social() -> Self {
        let target = TemporaryDatabaseTarget::reserve("reference-queries").expect("reserve target");
        let db = Database::create(target.path()).expect("create");
        let session = Self {
            db,
            target,
            lines: Vec::new(),
        };
        session.setup(SOCIAL);
        session
    }

    fn execute(
        &self,
        src: &str,
        params: &HashMap<String, Value>,
    ) -> Result<StatementOutcome, StatementFailure> {
        execute_statement(
            &self.db,
            src,
            params,
            &MemoryGovernor::new(1 << 20),
            Caps::default(),
            QueryLogCtx::default(),
        )
    }

    fn setup(&self, src: &str) -> StatementOutcome {
        self.execute(src, &HashMap::new())
            .unwrap_or_else(|failure| panic!("setup {src}: {:?}", failure.code))
    }

    /// Register an index and build it to completion, without the background scheduler.
    fn index(&self, src: &str) {
        let StatementOutcome::Ddl { job_id, .. } = self.setup(src) else {
            panic!("{src} registered no index job");
        };
        for _ in 0..1000 {
            match self
                .db
                .run_index_job_segment(IndexJobId(job_id), 64)
                .expect("index segment")
            {
                SegmentOutcome::Progressed => {}
                SegmentOutcome::Completed => return,
                SegmentOutcome::NoOp => panic!("{src}: the job had nothing to do"),
            }
        }
        panic!("{src}: the index job did not complete");
    }

    /// Require the plan of `src` to have `operator`, one that reads through an index. The plan is
    /// not part of the reference.
    fn assert_plan(&self, src: &str, operator: &str) {
        let plan = self.setup(&format!("EXPLAIN {src}"));
        assert!(
            format!("{plan:?}").contains(operator),
            "{src} has no {operator}: {plan:?}"
        );
    }

    fn run(&mut self, src: &str) {
        self.run_with(src, &[]);
    }

    fn run_with(&mut self, src: &str, params: &[(&str, Value)]) {
        let params: BTreeMap<&str, &Value> = params.iter().map(|(k, v)| (*k, v)).collect();
        self.lines.push(format!("statement {src}"));
        self.lines.extend(
            params
                .iter()
                .map(|(name, value)| format!("param {name}={}", render_value(value))),
        );
        let owned = params
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.clone()))
            .collect();
        let (kind, columns, rows) = match self.execute(src, &owned) {
            Ok(StatementOutcome::Rows { columns, rows }) => ("rows", columns, rows),
            Ok(StatementOutcome::Write { columns, rows }) => ("write", columns, rows),
            Ok(other) => panic!("{src}: unexpected outcome {other:?}"),
            Err(failure) => {
                self.lines.push(format!("outcome error {:?}", failure.code));
                return;
            }
        };
        let catalog = self.db.catalog().expect("catalog");
        let mut rendered: Vec<String> = rows
            .iter()
            .map(|row| {
                let cells: Vec<String> = row.iter().map(|c| render_cell(c, &catalog)).collect();
                format!("row {}", cells.join(" | "))
            })
            .collect();
        let ordered = src
            .rsplit_once("RETURN")
            .is_some_and(|(_, tail)| tail.contains("ORDER BY"));
        if !ordered {
            rendered.sort();
        }
        self.lines.push(format!("outcome {kind}"));
        let columns = recorded_headers(src, columns);
        self.lines.push(format!("columns {}", columns.join(",")));
        self.lines.push(format!(
            "compare {}",
            if ordered { "sequence" } else { "multiset" }
        ));
        self.lines.extend(rendered);
    }

    fn finish(self) -> Vec<String> {
        let Self {
            db,
            mut target,
            lines,
        } = self;
        drop(db);
        target.cleanup().expect("cleanup");
        lines
    }
}

/// The references of the `sum_avg` and `min_max_collect` rows were recorded when a column without
/// an alias was named `f(...)` and not by its text. They stay as recorded: the headers of those two
/// statements must be the text names, in order, and are then mapped to the recorded ones.
fn recorded_headers(src: &str, columns: Vec<String>) -> Vec<String> {
    let (now, recorded) = if src.contains("sum(p.age)") {
        (
            "city,sum(p.age),avg(p.age),sum(p.score),avg(p.score)",
            "city,sum(...),avg(...),sum(...),avg(...)",
        )
    } else if src.contains("collect(p.name)") {
        (
            "city,min(p.age),max(p.age),collect(p.name)",
            "city,min(...),max(...),collect(...)",
        )
    } else {
        return columns;
    };
    assert_eq!(columns, now.split(',').collect::<Vec<_>>(), "{src}");
    recorded.split(',').map(str::to_owned).collect()
}

fn name<T>(found: Result<Option<T>, StorageError>) -> T {
    found
        .expect("dictionary read")
        .expect("a stored id has a name")
}

fn render_named_props(props: &PropMap, catalog: &impl Catalog) -> String {
    let named: BTreeMap<String, String> = props
        .iter()
        .map(|(key, value)| (name(catalog.propkey_name(*key)), render_value(value)))
        .collect();
    let entries: Vec<String> = named.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("{{{}}}", entries.join(","))
}

/// Entities are written with their names resolved and without the database identity.
fn render_cell(cell: &ResultCell, catalog: &impl Catalog) -> String {
    let list = |cells: &[ResultCell]| {
        let cells: Vec<String> = cells.iter().map(|c| render_cell(c, catalog)).collect();
        format!("[{}]", cells.join(","))
    };
    match cell {
        ResultCell::Value(value) => render_value(value),
        ResultCell::Node(node) => {
            let labels: Vec<String> = node
                .labels
                .iter()
                .map(|l| name(catalog.label_name(*l)))
                .collect();
            format!(
                "node:{} [{}] {}",
                node.id.get(),
                labels.join(","),
                render_named_props(&node.props, catalog)
            )
        }
        ResultCell::Edge(edge) => format!(
            "edge:{} {} {}->{} {}",
            edge.id.get(),
            name(catalog.reltype_name(edge.ty)),
            edge.src.get(),
            edge.dst.get(),
            render_named_props(&edge.props, catalog)
        ),
        ResultCell::Path(path) => format!(
            "path nodes={:?} edges={:?}",
            path.nodes.iter().map(|n| n.get()).collect::<Vec<_>>(),
            path.edges.iter().map(|e| e.get()).collect::<Vec<_>>()
        ),
        ResultCell::List(cells) => list(cells),
        ResultCell::Map(map) => {
            let entries: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{k}={}", render_cell(v, catalog)))
                .collect();
            format!("{{{}}}", entries.join(","))
        }
    }
}

fn text(value: &str) -> Value {
    Value::Str(value.to_owned())
}

fn texts(values: &[&str]) -> Value {
    Value::List(values.iter().map(|v| text(v)).collect())
}

// ---- reads ----

fn query(src: &str) -> Vec<String> {
    let mut session = Session::social();
    session.run(src);
    session.finish()
}

fn indexed_query(index: &str, src: &str) -> Vec<String> {
    let mut session = Session::social();
    session.index(index);
    session.assert_plan(src, "IndexSeekScan");
    session.run(src);
    session.finish()
}

fn label_scan() -> Vec<String> {
    query("MATCH (p:Person) RETURN p")
}

fn property_filter() -> Vec<String> {
    query("MATCH (p:Person) WHERE p.city = 'Oslo' AND p.age > 30 RETURN p.name, p.age")
}

fn index_equality() -> Vec<String> {
    indexed_query(
        "CREATE INDEX ON :Person(name)",
        "MATCH (p:Person) WHERE p.name = 'Cat' RETURN p",
    )
}

fn index_range() -> Vec<String> {
    indexed_query(
        "CREATE INDEX ON :Person(age)",
        "MATCH (p:Person) WHERE p.age > 29 AND p.age <= 41 RETURN p.name, p.age \
         ORDER BY p.age, p.name",
    )
}

fn starts_with() -> Vec<String> {
    indexed_query(
        "CREATE INDEX ON :Person(name)",
        "MATCH (p:Person) WHERE p.name STARTS WITH 'A' RETURN p.name",
    )
}

fn outgoing_expand() -> Vec<String> {
    query("MATCH (a:Person {name: 'Ada'})-[r:KNOWS]->(b) RETURN r, b.name")
}

fn incoming_expand() -> Vec<String> {
    query("MATCH (a:Person {name: 'Ada'})<-[r:KNOWS]-(b) RETURN r, b.name")
}

fn undirected_expand() -> Vec<String> {
    query("MATCH (a:Person)-[r]-(b) WHERE a.name IN ['Ada', 'Alan'] RETURN a.name, r, b.name")
}

fn variable_length() -> Vec<String> {
    query("MATCH (a:Person {name: 'Ada'})-[p:KNOWS*1..3]->(b) RETURN b.name, p")
}

fn grouped_count() -> Vec<String> {
    query("MATCH (p:Person) RETURN p.city AS city, count(*) AS people, count(p.age) AS aged")
}

fn sum_avg() -> Vec<String> {
    query(
        "MATCH (p:Person) RETURN p.city AS city, sum(p.age), avg(p.age), sum(p.score), \
         avg(p.score)",
    )
}

/// The collected list keeps the order the `WITH` gives its input.
fn min_max_collect() -> Vec<String> {
    query(
        "MATCH (p:Person) WITH p ORDER BY p.name \
         RETURN p.city AS city, min(p.age), max(p.age), collect(p.name)",
    )
}

fn order_skip_limit() -> Vec<String> {
    query("MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC, p.name SKIP 1 LIMIT 3")
}

fn distinct() -> Vec<String> {
    query("MATCH (p:Person) RETURN DISTINCT p.city")
}

fn with_pipeline() -> Vec<String> {
    query(
        "MATCH (p:Person)-[:KNOWS]->(f) WITH p, count(f) AS friends WHERE p.age > 30 \
         MATCH (p)-[:WORKS_AT]->(c) RETURN p.name, friends, c.name",
    )
}

/// Matching on the unwound value needs an index on the matched property.
fn unwind() -> Vec<String> {
    let mut session = Session::social();
    session.index("CREATE INDEX ON :Person(name)");
    let src = "UNWIND $names AS n MATCH (p:Person {name: n}) RETURN n, p.age";
    session.assert_plan(src, "ApplySeek");
    session.run_with(src, &[("names", texts(&["Dan", "Nobody", "Ada", "Dan"]))]);
    session.finish()
}

fn parameters() -> Vec<String> {
    let mut session = Session::social();
    session.run_with(
        "MATCH (p:Person) WHERE p.age >= $min AND p.city IN $cities \
         RETURN p.name, $tag AS tag ORDER BY p.name SKIP $skip",
        &[
            ("min", Value::Int(36)),
            ("cities", texts(&["Oslo", "Lima"])),
            ("tag", Value::Float(-0.0)),
            ("skip", Value::Int(1)),
        ],
    );
    session.finish()
}

/// One property holding every kind of value, or nothing, ordered both ways with a unique second
/// key.
fn order_by_mixed() -> Vec<String> {
    let mut session = Session::social();
    let values = [
        Some(Value::Bool(true)),
        Some(Value::Bool(false)),
        Some(Value::Int(3)),
        Some(Value::Int(-1)),
        Some(Value::Int(2)),
        Some(Value::Float(2.0)),
        Some(Value::Float(2.5)),
        Some(Value::Float(-0.0)),
        Some(Value::Int(0)),
        Some(Value::Float(f64::NAN)),
        Some(Value::Float(f64::INFINITY)),
        Some(Value::Float(f64::NEG_INFINITY)),
        Some(text("b")),
        Some(text("a")),
        Some(text("")),
        Some(Value::List(vec![Value::Int(1), Value::Int(2)])),
        Some(Value::List(vec![Value::Int(0)])),
        None,
        None,
    ];
    let count = values.len();
    for (id, value) in (0..).zip(values) {
        let mut params = HashMap::from([("id".to_owned(), Value::Int(id))]);
        let src = match value {
            Some(value) => {
                params.insert("v".to_owned(), value);
                "CREATE (:Mixed {id: $id, v: $v})"
            }
            None => "CREATE (:Mixed {id: $id})",
        };
        session
            .execute(src, &params)
            .unwrap_or_else(|failure| panic!("setup {src}: {:?}", failure.code));
    }
    session.run("MATCH (m:Mixed) RETURN m.id, m.v ORDER BY m.v, m.id");
    session.run("MATCH (m:Mixed) RETURN m.id, m.v ORDER BY m.v DESC, m.id");
    let rows = session
        .lines
        .iter()
        .filter(|l| l.starts_with("row "))
        .count();
    assert_eq!(rows, 2 * count, "{:?}", session.lines);
    session.finish()
}

// ---- writes, each followed by what shows their effect ----

fn create_then_read() -> Vec<String> {
    let mut session = Session::social();
    session.run(
        "CREATE (f:Person {name: 'Fay', age: 23})-[k:KNOWS {since: 2023}]->(g:Person {name: 'Gil'}) \
         RETURN f, k, g",
    );
    session.run("MATCH (a:Person {name: 'Fay'})-[r]->(b) RETURN a, r, b");
    session.run("MATCH (p:Person) RETURN count(*) AS people");
    session.finish()
}

fn set_remove_then_read() -> Vec<String> {
    let mut session = Session::social();
    session.index("CREATE INDEX ON :Person(age)");
    session.run(
        "MATCH (p:Person {name: 'Cat'}) SET p.age = 30, p:Admin, p += {nick: 'C'} \
         REMOVE p.score RETURN p",
    );
    session.run("MATCH (p:Admin) RETURN p");
    let new_age = "MATCH (p:Person) WHERE p.age = 30 RETURN p.name";
    session.assert_plan(new_age, "IndexSeekScan");
    session.run(new_age);
    session.run("MATCH (p:Person) WHERE p.age = 29 RETURN p.name");
    session.run("MATCH (p:Admin) REMOVE p:Person, p.age");
    session.run("MATCH (p:Admin) RETURN p");
    session.run(new_age);
    session.finish()
}

fn delete_detach_then_read() -> Vec<String> {
    let mut session = Session::social();
    session.index("CREATE INDEX ON :Person(name)");
    session.run("MATCH (p:Person {name: 'Ada'}) DELETE p");
    session.run("MATCH (:Person {name: 'Cat'})-[r:KNOWS]->() DELETE r");
    session.run("MATCH (p:Person {name: 'Bob'}) DETACH DELETE p");
    session.run("MATCH (a)-[r]->(b) RETURN a.name, r, b.name");
    session.run("MATCH (p:Person) RETURN p.name");
    let deleted = "MATCH (p:Person) WHERE p.name = 'Bob' RETURN p.name";
    session.assert_plan(deleted, "IndexSeekScan");
    session.run(deleted);
    session.finish()
}

// ---- the check itself ----

#[test]
fn an_altered_value_fails_the_comparison() {
    let row = reference::row("queries", "order_skip_limit");
    let produced = order_skip_limit();
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify(row, None, &produced)
        .expect("unaltered reference passes");

    let at = fixture
        .lines
        .iter()
        .position(|l| l.starts_with("row "))
        .expect("the result has rows");
    fixture.lines[at].push('0');
    fixture.reseal();

    match fixture.verify(row, None, &produced) {
        Err(Refusal::Differs { line, .. }) => assert_eq!(line, at + 1),
        other => panic!("an altered value was not reported: {other:?}"),
    }
}

#[test]
fn listing_matches_registry() {
    reference::assert_listing(
        TARGET,
        &[
            "an_altered_value_fails_the_comparison",
            "listing_matches_registry",
        ],
    );
}
