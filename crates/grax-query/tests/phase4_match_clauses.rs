//! A relationship is used once within one `MATCH` clause, comma-separated paths included, and may
//! be used again by another clause (ADR-040). Fixed cases, then generated graphs and statements of
//! one to three clauses compared row by row with a brute-force model, under both planners.
//!
//! The seed is fixed. `GRAX_MODEL_SEEDS=<first>:<count>` runs other seeds for a longer run by hand.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write_and_commit, lower_physical, lower_statement,
    parse_statement, push_down_filters, select_naive_seed_and_order, select_seed_and_order,
    BindError, BoundStatement, ResultSet, Slot,
};
use grax_storage::{Database, SegmentOutcome, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;
use proptest::prelude::*;
use proptest::test_runner::{Config, RngSeed, TestRunner};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Planner {
    Cost,
    Naive,
}

/// Whether the cost planner builds a set of bound nodes to join `src`.
fn builds_a_set(db: &Database, src: &str) -> bool {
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
    format!("{:?}", lower_physical(seeded, &index)).contains("BuildSet")
}

fn run(db: &Database, src: &str, planner: Planner) -> ResultSet {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound =
        bind_statement(&parsed, &catalog).unwrap_or_else(|e| panic!("must bind {src}: {e}"));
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
    let seeded = match planner {
        Planner::Cost => {
            select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok")
        }
        Planner::Naive => select_naive_seed_and_order(pushed, &carried),
    };
    let physical = lower_physical(seeded, &index);
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    execute(
        &physical,
        &scopes,
        &topology,
        &db.catalog().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 28),
        Caps::default(),
    )
    .unwrap_or_else(|e| panic!("must execute {src}: {e}"))
}

/// The rows as sorted text, so two result multisets compare equal whatever order they came in.
fn rows_of(result: &ResultSet) -> Vec<Vec<i64>> {
    let mut rows: Vec<Vec<i64>> = result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| match cell {
                    ResultCell::Value(Value::Int(i)) => *i,
                    other => panic!("expected an integer, got {other:?}"),
                })
                .collect()
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// A graph of `nodes` nodes labelled `:N` (the first also `:First`) and `edges` of type `:R`.
struct Graph {
    owned: OwnedTemporaryDatabase<Database>,
    nodes: Vec<i64>,
    /// `(id, from, to)`, endpoints as indexes into `nodes`.
    edges: Vec<(i64, usize, usize)>,
}

fn graph(name: &str, nodes: usize, edges: &[(usize, usize)]) -> Graph {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let write = db.begin_write().unwrap();
    let node_label = write.intern_label("N").unwrap();
    let first = write.intern_label("First").unwrap();
    let rel = write.intern_reltype("R").unwrap();
    let ids: Vec<_> = (0..nodes)
        .map(|i| {
            let labels = if i == 0 {
                vec![node_label, first]
            } else {
                vec![node_label]
            };
            write.create_node(labels, PropMap::new()).unwrap()
        })
        .collect();
    let edge_ids = edges
        .iter()
        .map(|&(from, to)| {
            let id = write
                .create_edge(ids[from], ids[to], rel, PropMap::new())
                .unwrap();
            (id.get() as i64, from, to)
        })
        .collect();
    write.commit().unwrap();
    drop(borrowed);
    Graph {
        owned,
        nodes: ids.iter().map(|id| id.get() as i64).collect(),
        edges: edge_ids,
    }
}

fn counts(graph: &Graph, src: &str) -> usize {
    let borrowed = graph.owned.borrow();
    let cost = run(borrowed.handle(), src, Planner::Cost).rows.len();
    let naive = run(borrowed.handle(), src, Planner::Naive).rows.len();
    assert_eq!(cost, naive, "the planners disagree on {src}");
    cost
}

#[test]
fn a_later_clause_may_use_a_relationship_again() {
    let g = graph("clause-reuse", 2, &[(0, 1)]);
    for (src, rows) in [
        ("MATCH (a)-[:R]->(b) MATCH (a)-[:R]->(c) RETURN id(c)", 1),
        ("MATCH (a)-[:R]->(b), (a)-[:R]->(c) RETURN id(c)", 0),
        ("MATCH (a)-[:R]-(b) MATCH (b)-[:R]-(c) RETURN id(c)", 2),
        ("MATCH (a)-[:R]-(b)-[:R]-(c) RETURN id(c)", 0),
        (
            "MATCH (a)-[r]->(b) MATCH (a)-[s]->(b) MATCH (a)-[t]->(b) RETURN id(t)",
            1,
        ),
        ("MATCH (a)-[r]->(b) MATCH (a)-[*1..2]->(c) RETURN id(c)", 1),
        ("MATCH (a)-[*1..1]->(b) MATCH (a)-[s]->(c) RETURN id(c)", 1),
        ("MATCH (a)-[r]->(b), (a)-[*1..2]->(c) RETURN id(c)", 0),
        ("MATCH (a)-[*1..1]->(b), (a)-[s]->(c) RETURN id(c)", 0),
    ] {
        assert_eq!(counts(&g, src), rows, "{src}");
    }
    g.owned.close().unwrap();
}

#[test]
fn a_relationship_variable_named_again_is_the_same_relationship() {
    // Two parallel relationships, so "any relationship" and "that relationship" differ.
    let g = graph("clause-rebind", 2, &[(0, 1), (0, 1)]);
    for (src, rows) in [
        ("MATCH (a)-[r]->(b) MATCH (a)-[r]->(c) RETURN id(c)", 2),
        ("MATCH (a)-[r]->(b) MATCH (b)<-[r]-(c) RETURN id(c)", 2),
        ("MATCH (a)-[r]->(b) MATCH (b)-[r]->(c) RETURN id(c)", 0),
        (
            "MATCH (a)-[r]->(b) MATCH (a)-[r]->(c), (a)-[s]->(d) RETURN id(s)",
            2,
        ),
        (
            "MATCH (a)-[r]->(b) MATCH (a)-[r]->(c) MATCH (c)<-[r]-(d) RETURN id(d)",
            2,
        ),
        (
            "MATCH (a)-[r]->(b) WITH a, r MATCH (a)-[r]->(c) RETURN id(c)",
            2,
        ),
    ] {
        assert_eq!(counts(&g, src), rows, "{src}");
    }
    g.owned.close().unwrap();
}

/// `(:N {k: 0})` with two relationships to `(:N {k: 1})`, carrying `w: 1` and `w: 2`, and an
/// online index on `:N(k)`. Returns the database and the two relationship ids.
fn keyed_graph(name: &str) -> (OwnedTemporaryDatabase<Database>, [i64; 2]) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("N").unwrap();
    let rel = write.intern_reltype("R").unwrap();
    let k = write.intern_propkey("k").unwrap();
    let w = write.intern_propkey("w").unwrap();
    let props = |key, value| [(key, Value::Int(value))].into_iter().collect::<PropMap>();
    let from = write.create_node(vec![label], props(k, 0)).unwrap();
    let to = write.create_node(vec![label], props(k, 1)).unwrap();
    let ids = [1, 2].map(|weight| {
        let id = write.create_edge(from, to, rel, props(w, weight)).unwrap();
        id.get() as i64
    });
    write.commit().unwrap();
    let job = db.create_index(label, k).unwrap();
    loop {
        match db.run_index_job_segment(job, 64).unwrap() {
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("index job never progressed"),
            SegmentOutcome::Progressed => continue,
        }
    }
    drop(borrowed);
    (owned, ids)
}

/// The rows of `src`, the same under both planners.
fn rows(db: &Database, src: &str) -> Vec<Vec<i64>> {
    let cost = rows_of(&run(db, src, Planner::Cost));
    let naive = rows_of(&run(db, src, Planner::Naive));
    assert_eq!(cost, naive, "the planners disagree on {src}");
    cost
}

fn write(db: &Database, src: &str) {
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
    let txn = db.begin_write().unwrap();
    let view = txn.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    execute_write_and_commit(
        &physical,
        &scopes,
        txn,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 28),
        Caps::default(),
        None,
        None,
    )
    .unwrap_or_else(|e| panic!("must execute {src}: {e}"));
}

#[test]
fn clauses_anchored_by_two_indexed_values_may_share_a_relationship() {
    let (owned, [first, second]) = keyed_graph("clause-anchors");
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let anchored = "MATCH (a:N {k: 0})-[r]->(b:N {k: 1}) MATCH (a)-[s]->(b) RETURN id(r), id(s)";
    assert_eq!(
        rows(db, anchored),
        [
            [first, first],
            [first, second],
            [second, first],
            [second, second],
        ]
    );
    assert!(builds_a_set(db, anchored));
    // No node variable is shared: a carried value anchors the later clause.
    let rebound = "MATCH (a:N {k: 0})-[r]->(b) WITH r, 1 AS to \
                   MATCH (c:N {k: to})<-[r]-(d) RETURN id(r)";
    assert_eq!(
        rows_of(&run(db, rebound, Planner::Cost)),
        [[first], [second]]
    );
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn a_variable_length_variable_named_in_a_later_clause_is_refused() {
    let (owned, _) = keyed_graph("clause-rebind-variable-length");
    let borrowed = owned.borrow();
    let catalog = borrowed.handle().catalog().unwrap();
    let first = "MATCH (a)-[r:R*1..2]->(b)";
    for later in [
        "MATCH (a)-[r]->(c)",
        "MATCH (a)-[r*1..2]->(c)",
        "WITH a, r MATCH (a)-[r]->(c)",
        "WITH a, r MATCH (a)-[r*1..2]->(c)",
        "WITH a, r AS s MATCH (a)-[s]->(c)",
        "WITH a, r AS s MATCH (a)-[s*1..2]->(c)",
    ] {
        let src = format!("{first} {later} RETURN a");
        let parsed = parse_statement(&src).expect("must parse");
        let res = bind_statement(&parsed, &catalog);
        assert!(
            matches!(res, Err(BindError::VariableAlreadyBound { .. })),
            "{src}: {res:?}"
        );
    }
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn a_relationship_named_again_keeps_its_property_filter() {
    let (owned, [_, second]) = keyed_graph("clause-rebind-filter");
    let borrowed = owned.borrow();
    let src = "MATCH (a)-[r]->(b) MATCH (a)-[r {w: 2}]->(c) RETURN id(r)";
    assert_eq!(rows(borrowed.handle(), src), [[second]]);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn deleting_what_two_clauses_both_bound_deletes_it_once() {
    let (owned, _) = keyed_graph("clause-delete");
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    write(db, "MATCH (a)-[r]->(b) MATCH (a)-[s]->(c) DELETE r, s");
    assert!(rows(db, "MATCH (a)-[r]->(b) RETURN id(r)").is_empty());
    drop(borrowed);
    owned.close().unwrap();
}

// ---------------------------------------------------------------------------------------------
// The model.
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Arrow {
    Out,
    In,
    Either,
}

#[derive(Clone, Copy, Debug)]
struct Hop {
    arrow: Arrow,
    /// The node variable at the far end.
    to: usize,
    /// `*1..2` instead of one relationship.
    variable_length: bool,
    /// Name the relationship an earlier clause bound, if there is one, picked by this.
    again: Option<usize>,
}

#[derive(Clone, Debug)]
struct PathPattern {
    /// Which already used node variable the path starts at, so the pattern stays connected.
    start: usize,
    hops: Vec<Hop>,
}

type Clause = Vec<PathPattern>;

const MAX_STEPS: usize = 6;

/// A statement with more rows than this is left out: a few self-loops multiply into more rows than
/// the statement's memory limit holds.
const MAX_ROWS: usize = 5_000;

/// One relationship step of a statement, resolved.
struct Step {
    clause: usize,
    from: usize,
    to: usize,
    arrow: Arrow,
    variable_length: bool,
    /// The relationship variable, `None` for a variable-length step.
    rel: Option<usize>,
}

/// The statement text, its steps and the number of node and relationship variables.
fn statement(clauses: &[Clause]) -> (String, Vec<Step>, usize, usize) {
    let mut used_nodes = vec![0usize];
    let mut steps = Vec::new();
    let mut rels = 0usize;
    let mut text = String::new();
    for (clause, paths) in clauses.iter().enumerate() {
        let earlier = rels;
        let mut named_here = BTreeSet::new();
        let mut written = Vec::new();
        for path in paths {
            let mut from = used_nodes[path.start % used_nodes.len()];
            let mut out = format!("(n{from})");
            // A statement of many steps has too many rows to list.
            for hop in path.hops.iter().take(MAX_STEPS - steps.len()) {
                if !used_nodes.contains(&hop.to) {
                    used_nodes.push(hop.to);
                }
                let again = hop
                    .again
                    .filter(|_| !hop.variable_length && earlier > 0)
                    .map(|pick| pick % earlier)
                    .filter(|rel| named_here.insert(*rel));
                let (body, rel) = if hop.variable_length {
                    ("[:R*1..2]".to_string(), None)
                } else {
                    let rel = again.unwrap_or_else(|| {
                        rels += 1;
                        rels - 1
                    });
                    (format!("[r{rel}:R]"), Some(rel))
                };
                let (left, right) = match hop.arrow {
                    Arrow::Out => ("-", "->"),
                    Arrow::In => ("<-", "-"),
                    Arrow::Either => ("-", "-"),
                };
                out.push_str(&format!("{left}{body}{right}(n{})", hop.to));
                steps.push(Step {
                    clause,
                    from,
                    to: hop.to,
                    arrow: hop.arrow,
                    variable_length: hop.variable_length,
                    rel,
                });
                from = hop.to;
            }
            written.push(out);
        }
        text.push_str(&format!("MATCH {} ", written.join(", ")));
    }
    used_nodes.sort_unstable();
    let returned: Vec<String> = used_nodes
        .iter()
        .map(|n| format!("id(n{n})"))
        .chain((0..rels).map(|r| format!("id(r{r})")))
        .collect();
    text.push_str(&format!("RETURN {}", returned.join(", ")));
    // Node variables are a subset of `0..3`; the model indexes by variable number.
    (text, steps, 3, rels)
}

struct Model<'a> {
    graph: &'a Graph,
    steps: &'a [Step],
    nodes: Vec<Option<usize>>,
    rels: Vec<Option<usize>>,
    /// `(clause, edge index)` for every relationship in use.
    used: Vec<(usize, usize)>,
    rows: Vec<Vec<i64>>,
}

impl Model<'_> {
    /// Every `(edge, far node)` a step in `arrow` direction can take from `node`, a self-loop once.
    fn hops(&self, node: usize, arrow: Arrow) -> Vec<(usize, usize)> {
        let mut found = Vec::new();
        for (edge, &(_, from, to)) in self.graph.edges.iter().enumerate() {
            let outgoing = from == node && !matches!(arrow, Arrow::In);
            let incoming = to == node && !matches!(arrow, Arrow::Out);
            if outgoing {
                found.push((edge, to));
            } else if incoming {
                found.push((edge, from));
            }
        }
        found
    }

    fn step(&mut self, index: usize) {
        if self.rows.len() > MAX_ROWS {
            return;
        }
        if index == self.steps.len() {
            let row = self
                .nodes
                .iter()
                .flatten()
                .map(|&n| self.graph.nodes[n])
                .chain(
                    self.rels
                        .iter()
                        .map(|r| self.graph.edges[r.expect("bound")].0),
                )
                .collect();
            self.rows.push(row);
            return;
        }
        let from = self.steps[index].from;
        match self.nodes[from] {
            Some(node) => self.walk(index, node, 0),
            None => {
                for node in 0..self.graph.nodes.len() {
                    self.nodes[from] = Some(node);
                    self.walk(index, node, 0);
                }
                self.nodes[from] = None;
            }
        }
    }

    /// Extends step `index` by one relationship from `node`, `depth` already taken.
    fn walk(&mut self, index: usize, node: usize, depth: usize) {
        let (clause, to, arrow, variable_length, rel) = {
            let s = &self.steps[index];
            (s.clause, s.to, s.arrow, s.variable_length, s.rel)
        };
        for (edge, other) in self.hops(node, arrow) {
            if self.rows.len() > MAX_ROWS {
                return;
            }
            if self.used.contains(&(clause, edge)) {
                continue;
            }
            let bound_rel = rel.and_then(|r| self.rels[r]);
            if bound_rel.is_some_and(|bound| bound != edge) {
                continue;
            }
            self.used.push((clause, edge));
            if let Some(r) = rel {
                self.rels[r] = Some(edge);
            }
            match self.nodes[to] {
                Some(bound) if bound == other => self.step(index + 1),
                Some(_) => {}
                None => {
                    self.nodes[to] = Some(other);
                    self.step(index + 1);
                    self.nodes[to] = None;
                }
            }
            if variable_length && depth == 0 {
                self.walk(index, other, 1);
            }
            if let Some(r) = rel {
                self.rels[r] = bound_rel;
            }
            self.used.pop();
        }
    }
}

/// The sorted rows, or `None` past `MAX_ROWS`.
fn model(
    graph: &Graph,
    steps: &[Step],
    node_vars: usize,
    rel_vars: usize,
) -> Option<Vec<Vec<i64>>> {
    let mut model = Model {
        graph,
        steps,
        nodes: vec![None; node_vars],
        rels: vec![None; rel_vars],
        used: Vec::new(),
        rows: Vec::new(),
    };
    model.step(0);
    if model.rows.len() > MAX_ROWS {
        return None;
    }
    model.rows.sort_unstable();
    Some(model.rows)
}

fn hop() -> impl Strategy<Value = Hop> {
    (
        prop_oneof![Just(Arrow::Out), Just(Arrow::In), Just(Arrow::Either)],
        0usize..3,
        prop::bool::weighted(0.15),
        prop::option::weighted(0.25, 0usize..8),
    )
        .prop_map(|(arrow, to, variable_length, again)| Hop {
            arrow,
            to,
            variable_length,
            again,
        })
}

fn clause() -> impl Strategy<Value = Clause> {
    let path = (0usize..3, prop::collection::vec(hop(), 1..=2))
        .prop_map(|(start, hops)| PathPattern { start, hops });
    prop::collection::vec(path, 1..=2)
}

#[test]
fn generated_statements_match_the_model() {
    let graphs = (
        1usize..=3,
        prop::collection::vec((0usize..3, 0usize..3), 1..=5),
    );
    let statements = prop::collection::vec(prop::collection::vec(clause(), 1..=3), 12);
    let longer = std::env::var("GRAX_MODEL_SEEDS").ok().map(|text| {
        let (first, count) = text.split_once(':').expect("<first>:<count>");
        let first: u64 = first.parse().expect("first seed");
        first..first + count.parse::<u64>().expect("seed count")
    });
    let asked = Cell::new(0usize);
    let left_out = Cell::new(0usize);
    for seed in longer.unwrap_or(1..2) {
        let mut runner = TestRunner::new(Config {
            cases: 40,
            failure_persistence: None,
            rng_seed: RngSeed::Fixed(seed),
            // Milliseconds; well inside the test's own time limit, so a failure is reported.
            max_shrink_time: 30_000,
            ..Config::default()
        });
        runner
            .run(&(&graphs, &statements), |((nodes, edges), statements)| {
                let edges: Vec<_> = edges
                    .into_iter()
                    .map(|(from, to)| (from % nodes, to % nodes))
                    .collect();
                let g = graph("clause-model", nodes, &edges);
                for clauses in &statements {
                    let (text, steps, node_vars, rel_vars) = statement(clauses);
                    let Some(expected) = model(&g, &steps, node_vars, rel_vars) else {
                        left_out.set(left_out.get() + 1);
                        continue;
                    };
                    asked.set(asked.get() + 1);
                    let borrowed = g.owned.borrow();
                    for planner in [Planner::Cost, Planner::Naive] {
                        let got = rows_of(&run(borrowed.handle(), &text, planner));
                        prop_assert_eq!(&got, &expected, "{:?} {} on {:?}", planner, text, edges);
                    }
                }
                g.owned.close().unwrap();
                Ok(())
            })
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
    let (asked, left_out) = (asked.get(), left_out.get());
    println!("{asked} statements compared, {left_out} left out");
    assert!(
        left_out * 10 < asked + left_out,
        "too many statements left out: {left_out} of {}",
        asked + left_out
    );
}
