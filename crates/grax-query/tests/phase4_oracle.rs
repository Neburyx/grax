//! Phase 4 slice 19b gate: `results_match_oracle` (`plan/4/phase-4-slices.md` slice 19).
//!
//! `grax-testkit::ModelGraph` (the CRUD/topology-parity oracle used since P1/P3) has no
//! pattern-matching capability at all — it only answers single node/edge/neighbor/degree lookups,
//! never a multi-hop connected-pattern query. This file builds the missing piece from scratch, kept
//! local (not promoted to `grax-testkit`) since it's specific to this crate's own small fixed query
//! vocabulary, not a general-purpose reusable model: a brute-force connected-pattern matcher over a
//! random small in-memory graph, exercised against `grax-query`'s real `execute()` pipeline.
//!
//! **Deliberate scope limits** (documented, not silent gaps): outgoing (`->`) relationships only (no
//! `<-`/undirected — direction is a solved, separately-tested concern elsewhere, e.g.
//! `phase4_exec.rs`'s `expand_fanout_directions_and_type_filter`); a fixed vocabulary of 2 labels/2
//! relationship types (kept small so the brute-force oracle itself stays trivially, visibly
//! correct); no self-loops and at most one edge per `(src, dst, type)` triple in the generated graph
//! (a duplicate parallel edge would make `MATCH (a)-[:T]->(b)` legitimately emit one row *per edge*
//! even though this file's queries never bind/return the relationship itself — dedup up front avoids
//! a multiplicity mismatch that isn't about pattern-matching correctness at all). Every node also
//! carries a small (`0..SCORES`) integer `score` property, and [`Shape::OneHopFiltered`] exercises
//! an inline property-equality filter on top of the label/edge checks every other shape already
//! covers — properties/`WHERE`, aggregates, `ORDER BY`/`DISTINCT`, var-length, and multi-`WITH`
//! segments are still out of this file's scope (a genuinely broader oracle, not a gap silently
//! passed over); `phase4_gate.rs`'s hand-written differentials (`index_residual_matches_scan`,
//! `multi_anchor_matches_single_seed`, etc.) are what actually exercises those, at fixed examples
//! rather than through this generator.

use std::collections::{BTreeMap, BTreeSet, HashMap as StdHashMap};

use grax_core::{MemoryGovernor, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    select_seed_and_order, BoundStatement, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;
use proptest::prelude::*;

const LABELS: [&str; 2] = ["A", "B"];
const RELS: [&str; 2] = ["R1", "R2"];
const N_NODES: usize = 5;
/// The small integer range every node's `score` property is drawn from — small enough that the
/// property filter in [`Shape::OneHopFiltered`] routinely both matches and excludes real nodes.
const SCORES: usize = 3;

// ============================================================================================
// The generated graph: node labels + deduped, self-loop-free, directed (src,dst,type) edges.
// ============================================================================================

#[derive(Clone, Debug)]
struct GenGraph {
    node_labels: Vec<usize>,
    node_scores: Vec<usize>,
    edges: BTreeSet<(usize, usize, usize)>,
}

fn graph_strategy() -> impl Strategy<Value = GenGraph> {
    let nodes = prop::collection::vec(0..LABELS.len(), N_NODES);
    let scores = prop::collection::vec(0..SCORES, N_NODES);
    let raw_edges = prop::collection::vec(
        (0..N_NODES, 0..N_NODES, 0..RELS.len()).prop_filter("no self loops", |(s, d, _)| s != d),
        0..(N_NODES * 3),
    );
    (nodes, scores, raw_edges).prop_map(|(node_labels, node_scores, raw_edges)| GenGraph {
        node_labels,
        node_scores,
        edges: raw_edges.into_iter().collect(),
    })
}

// ============================================================================================
// The pattern shapes this file's oracle knows how to both (a) render as Cypher source and (b)
// brute-force-match directly over a `GenGraph` — outgoing-only, a-b(-c) node chains/cycles.
// ============================================================================================

#[derive(Clone, Debug)]
enum Shape {
    Single {
        label: usize,
    },
    OneHop {
        la: usize,
        ty: usize,
        lb: usize,
    },
    Chain2 {
        la: usize,
        ty1: usize,
        lb: usize,
        ty2: usize,
        lc: usize,
    },
    Triangle {
        la: usize,
        ty1: usize,
        lb: usize,
        ty2: usize,
        lc: usize,
        ty3: usize,
    },
    /// `MATCH (a:LA {score: SCORE_A})-[:TY]->(b:LB) RETURN a, b` — the one shape exercising an
    /// inline property-equality filter, on top of the label/edge checks every other shape covers.
    OneHopFiltered {
        la: usize,
        score_a: usize,
        ty: usize,
        lb: usize,
    },
}

fn shape_strategy() -> impl Strategy<Value = Shape> {
    let l = 0..LABELS.len();
    let t = 0..RELS.len();
    let s = 0..SCORES;
    prop_oneof![
        l.clone().prop_map(|label| Shape::Single { label }),
        (l.clone(), t.clone(), l.clone()).prop_map(|(la, ty, lb)| Shape::OneHop { la, ty, lb }),
        (l.clone(), t.clone(), l.clone(), t.clone(), l.clone()).prop_map(
            |(la, ty1, lb, ty2, lc)| Shape::Chain2 {
                la,
                ty1,
                lb,
                ty2,
                lc
            }
        ),
        (
            l.clone(),
            t.clone(),
            l.clone(),
            t.clone(),
            l.clone(),
            t.clone()
        )
            .prop_map(|(la, ty1, lb, ty2, lc, ty3)| Shape::Triangle {
                la,
                ty1,
                lb,
                ty2,
                lc,
                ty3
            }),
        (l.clone(), s, t, l).prop_map(|(la, score_a, ty, lb)| Shape::OneHopFiltered {
            la,
            score_a,
            ty,
            lb
        }),
    ]
}

fn to_query(shape: &Shape) -> String {
    match shape {
        Shape::Single { label } => format!("MATCH (a:{}) RETURN a", LABELS[*label]),
        Shape::OneHop { la, ty, lb } => {
            format!(
                "MATCH (a:{})-[:{}]->(b:{}) RETURN a, b",
                LABELS[*la], RELS[*ty], LABELS[*lb]
            )
        }
        Shape::Chain2 {
            la,
            ty1,
            lb,
            ty2,
            lc,
        } => format!(
            "MATCH (a:{})-[:{}]->(b:{})-[:{}]->(c:{}) RETURN a, b, c",
            LABELS[*la], RELS[*ty1], LABELS[*lb], RELS[*ty2], LABELS[*lc]
        ),
        Shape::Triangle {
            la,
            ty1,
            lb,
            ty2,
            lc,
            ty3,
        } => format!(
            "MATCH (a:{})-[:{}]->(b:{})-[:{}]->(c:{})-[:{}]->(a) RETURN a, b, c",
            LABELS[*la], RELS[*ty1], LABELS[*lb], RELS[*ty2], LABELS[*lc], RELS[*ty3]
        ),
        Shape::OneHopFiltered {
            la,
            score_a,
            ty,
            lb,
        } => format!(
            "MATCH (a:{} {{score: {score_a}}})-[:{}]->(b:{}) RETURN a, b",
            LABELS[*la], RELS[*ty], LABELS[*lb]
        ),
    }
}

/// The brute-force oracle: every node-index tuple satisfying `shape` over `graph`, by exhaustive
/// enumeration — the whole point is that this is obviously, trivially correct, not fast.
fn oracle_match(graph: &GenGraph, shape: &Shape) -> Vec<Vec<usize>> {
    let n = graph.node_labels.len();
    let has_edge = |i: usize, j: usize, ty: usize| graph.edges.contains(&(i, j, ty));
    let label_ok = |i: usize, l: usize| graph.node_labels[i] == l;
    let mut out = Vec::new();
    match shape {
        Shape::Single { label } => {
            for i in 0..n {
                if label_ok(i, *label) {
                    out.push(vec![i]);
                }
            }
        }
        Shape::OneHop { la, ty, lb } => {
            for i in 0..n {
                for j in 0..n {
                    if label_ok(i, *la) && label_ok(j, *lb) && has_edge(i, j, *ty) {
                        out.push(vec![i, j]);
                    }
                }
            }
        }
        Shape::Chain2 {
            la,
            ty1,
            lb,
            ty2,
            lc,
        } => {
            for i in 0..n {
                for j in 0..n {
                    for k in 0..n {
                        if label_ok(i, *la)
                            && label_ok(j, *lb)
                            && label_ok(k, *lc)
                            && has_edge(i, j, *ty1)
                            && has_edge(j, k, *ty2)
                        {
                            out.push(vec![i, j, k]);
                        }
                    }
                }
            }
        }
        Shape::Triangle {
            la,
            ty1,
            lb,
            ty2,
            lc,
            ty3,
        } => {
            for i in 0..n {
                for j in 0..n {
                    for k in 0..n {
                        if label_ok(i, *la)
                            && label_ok(j, *lb)
                            && label_ok(k, *lc)
                            && has_edge(i, j, *ty1)
                            && has_edge(j, k, *ty2)
                            && has_edge(k, i, *ty3)
                        {
                            out.push(vec![i, j, k]);
                        }
                    }
                }
            }
        }
        Shape::OneHopFiltered {
            la,
            score_a,
            ty,
            lb,
        } => {
            for i in 0..n {
                for j in 0..n {
                    if label_ok(i, *la)
                        && graph.node_scores[i] == *score_a
                        && label_ok(j, *lb)
                        && has_edge(i, j, *ty)
                    {
                        out.push(vec![i, j]);
                    }
                }
            }
        }
    }
    out
}

// ============================================================================================
// Materialize a GenGraph into a real Database, and run a query through the real pipeline.
// ============================================================================================

fn materialize(db: &Database, graph: &GenGraph) -> StdHashMap<usize, grax_core::NodeId> {
    let w = db.begin_write().unwrap();
    let label_ids: Vec<_> = LABELS.iter().map(|l| w.intern_label(l).unwrap()).collect();
    let rel_ids: Vec<_> = RELS.iter().map(|r| w.intern_reltype(r).unwrap()).collect();
    let score_prop = w.intern_propkey("score").unwrap();
    w.commit().unwrap();

    let mut node_ids = StdHashMap::new();
    for (idx, &label) in graph.node_labels.iter().enumerate() {
        let mut props = PropMap::new();
        props.insert(score_prop, Value::Int(graph.node_scores[idx] as i64));
        let id = db.create_node(vec![label_ids[label]], props).unwrap();
        node_ids.insert(idx, id);
    }
    for &(src, dst, ty) in &graph.edges {
        db.create_edge(node_ids[&src], node_ids[&dst], rel_ids[ty], PropMap::new())
            .unwrap();
    }
    node_ids
}

fn run_query(db: &Database, src: &str) -> Vec<Vec<grax_core::NodeId>> {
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
    let rs = execute(
        &physical,
        &scopes,
        &topo,
        &catalog2,
        &std::collections::HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .expect("execution ok");

    rs.rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|cell| match cell {
                    ResultCell::Node(n) => n.id,
                    other => panic!("expected a node cell, got {other:?}"),
                })
                .collect()
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    #[test]
    fn results_match_oracle(graph in graph_strategy(), shape in shape_strategy()) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("prop").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let node_ids = materialize(db, &graph);
        let reverse: StdHashMap<grax_core::NodeId, usize> =
            node_ids.iter().map(|(&idx, &id)| (id, idx)).collect();

        let query = to_query(&shape);
        let mut engine_rows: Vec<Vec<usize>> = run_query(db, &query)
            .into_iter()
            .map(|row| row.into_iter().map(|id| reverse[&id]).collect())
            .collect();
        let mut oracle_rows: Vec<Vec<usize>> = oracle_match(&graph, &shape);
        // Bag (order-independent, but count-sensitive) comparison — these queries have no `ORDER
        // BY`, matching `phase-4-query-language.md`'s qualified differential-testing semantics.
        engine_rows.sort_unstable();
        oracle_rows.sort_unstable();

        drop(borrowed);
        owned.close().unwrap();

        prop_assert_eq!(
            engine_rows, oracle_rows,
            "engine and brute-force oracle disagree for {:?} over {:?}", shape, graph
        );
    }
}
