//! End-to-end test of the Grax side of the benchmark: build a small dataset through the SAME loader
//! the benchmark uses, then assert every workload's answer against the generator's own prediction.
//!
//! This is what makes a Grax benchmark number believable on its own terms: if the engine returned
//! wrong or partial answers, the latency figures would be measuring the wrong work. `bench/py/parity.py`
//! then extends the same idea across engines against the real loaded databases.
#![forbid(unsafe_code)]

use grax::{params, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::*;
use std::collections::BTreeSet;

const NODES: u64 = 20_000;

fn create_fixture_database(
    tag: &str,
    order: EdgeOrder,
    build_property_index: bool,
) -> OwnedTemporaryDatabase<grax::Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let spec = Spec::scaled(NODES);
    let budget = Budget {
        ceiling_mib: 2048,
        cache_mib: 512,
    };
    let database = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(create_db(
            path.to_str().unwrap(),
            budget,
            load_limits(4_000_000, 512),
        ))
    })
    .unwrap();
    let db = database.handle();
    let dict = intern(db);
    load_bulk(db, &dict, &spec, 20_000, 40_000, false, order);
    if build_property_index {
        build_index(db, &dict);
    }
    database
}

fn fixture() -> (OwnedTemporaryDatabase<grax::Database>, Spec) {
    (
        create_fixture_database("graxbench-e2e", EdgeOrder::AsWritten, true),
        Spec::scaled(NODES),
    )
}

/// `ResultCell` deliberately implements no `PartialEq` (it spans stored values and entity
/// projections), so the test extracts the scalar it expects and compares that.
fn as_int(c: &grax::ResultCell) -> i64 {
    match c {
        grax::ResultCell::Value(Value::Int(n)) => *n,
        other => panic!("expected an Int cell, got {other:?}"),
    }
}

fn as_str(c: &grax::ResultCell) -> String {
    match c {
        grax::ResultCell::Value(Value::Str(s)) => s.clone(),
        other => panic!("expected a Str cell, got {other:?}"),
    }
}

/// One scalar out of a single-row, single-column result.
fn scalar(db: &grax::Database, stmt: &str) -> i64 {
    let rs = db.session().run(stmt, params! {}).expect(stmt);
    assert_eq!(rs.rows.len(), 1, "expected one row from {stmt}");
    as_int(&rs.rows[0][0])
}

/// The full `(src.key, dst.key, weight)` multiset of every `KNOWS` edge in `db`, sorted — the
/// generated edge set itself, independent of `EdgeId`/adjacency ordering.
fn all_edge_triples(db: &grax::Database) -> Vec<(i64, i64, i64)> {
    let rs = db
        .session()
        .run(
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.key AS ak, b.key AS bk, r.weight AS w",
            params! {},
        )
        .expect("scan every edge");
    let mut triples: Vec<(i64, i64, i64)> = rs
        .rows
        .iter()
        .map(|row| (as_int(&row[0]), as_int(&row[1]), as_int(&row[2])))
        .collect();
    triples.sort_unstable();
    triples
}

/// `EdgeOrder::SortedByDst` (`plan/write-read-perf-findings.md` §A.5-#3) changes `EdgeId`
/// allocation order — and therefore physical adjacency layout — relative to the baseline
/// `AsWritten` order, but must create the IDENTICAL set of `(src, dst, weight)` edges. This is the
/// oracle for that: two databases built from the same spec, one per order, must agree on the full
/// edge multiset even though nothing about IDs or on-disk layout is asserted to match.
#[test]
fn sorted_by_dst_edge_order_creates_the_identical_edge_multiset_as_as_written() {
    let as_written = create_fixture_database(
        "graxbench-e2e-order-as-written",
        EdgeOrder::AsWritten,
        false,
    );
    let sorted = create_fixture_database(
        "graxbench-e2e-order-sorted-by-dst",
        EdgeOrder::SortedByDst,
        false,
    );
    let db_as_written = as_written.handle();
    let db_sorted = sorted.handle();

    assert_eq!(
        db_as_written.storage().node_count().unwrap(),
        db_sorted.storage().node_count().unwrap()
    );
    assert_eq!(
        db_as_written.storage().edge_count().unwrap(),
        db_sorted.storage().edge_count().unwrap()
    );
    assert_eq!(
        all_edge_triples(db_as_written),
        all_edge_triples(db_sorted),
        "sorted-by-dst must produce the identical (src,dst,weight) edge multiset as as-written"
    );

    as_written.close().unwrap();
    sorted.close().unwrap();
}

#[test]
fn the_loaded_graph_matches_the_generator_and_every_workload_answers_correctly() {
    let (database, spec) = fixture();
    let db = database.handle();

    // --- the graph as a whole -----------------------------------------------------------------
    assert_eq!(
        scalar(db, "MATCH (n:Person) RETURN count(*) AS n"),
        spec.nodes as i64,
        "node count"
    );
    assert_eq!(
        scalar(
            db,
            "MATCH (:Person)-[:KNOWS]->(:Person) RETURN count(*) AS n"
        ),
        spec.edges() as i64,
        "edge count"
    );

    // --- per-node properties and neighbours, against the generator's own prediction ------------
    for k in query_keys(&spec, 1, 40) {
        let rs = db
            .session()
            .run(
                &format!(
                    "MATCH (n:Person {{key: {k}}}) RETURN n.name AS name, n.age AS age, \
                     n.country AS country"
                ),
                params! {},
            )
            .expect("point lookup");
        assert_eq!(rs.rows.len(), 1, "exactly one node has key {k}");
        let row = &rs.rows[0];
        assert_eq!(as_str(&row[0]), node_name(k), "name({k})");
        assert_eq!(as_int(&row[1]), node_age(spec.seed, k), "age({k})");
        assert_eq!(as_str(&row[2]), node_country(spec.seed, k), "country({k})");

        // one_hop must return exactly the generated destination multiset.
        let hop = db
            .session()
            .run(
                &format!("MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN b.key AS key"),
                params! {},
            )
            .expect("one hop");
        let mut got: Vec<i64> = hop.rows.iter().map(|r| as_int(&r[0])).collect();
        got.sort_unstable();
        let mut want: Vec<i64> = (0..spec.edges_per_node)
            .map(|j| edge_dst(&spec, k, j) as i64)
            .collect();
        want.sort_unstable();
        assert_eq!(got, want, "one_hop neighbours of {k}");

        // degree agrees with the out-edge count.
        assert_eq!(
            scalar(
                db,
                &format!("MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN count(*) AS n")
            ),
            spec.edges_per_node as i64,
            "degree({k})"
        );

        // two_hop must equal the sum of the neighbours' own out-degrees, which is a fixed
        // out-degree times the neighbour count for this generator.
        assert_eq!(
            scalar(
                db,
                &format!(
                    "MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) \
                     RETURN count(*) AS n"
                )
            ),
            (spec.edges_per_node * spec.edges_per_node) as i64,
            "two_hop({k})"
        );
    }

    // --- scan workloads -----------------------------------------------------------------------
    // The country histogram over the whole dataset must match the generator exactly, and the parts
    // must sum to the whole (so no scan is quietly dropping or double-counting rows).
    let mut total = 0i64;
    for c in COUNTRIES {
        let got = scalar(
            db,
            &format!("MATCH (n:Person) WHERE n.country = '{c}' RETURN count(*) AS n"),
        );
        let want = (0..spec.nodes)
            .filter(|&i| node_country(spec.seed, i) == c)
            .count() as i64;
        assert_eq!(got, want, "country_count({c})");
        total += got;
    }
    assert_eq!(
        total, spec.nodes as i64,
        "country counts must partition the label"
    );

    // The range scan over keys is exact because keys are dense `0..nodes`.
    assert_eq!(
        scalar(
            db,
            "MATCH (n:Person) WHERE n.key >= 1000 AND n.key < 2000 RETURN count(*) AS n"
        ),
        1000,
        "range_scan"
    );

    // --- variable-length paths ----------------------------------------------------------------
    // A 1..3 expansion enumerates 4 + 16 + 64 walks for a uniform out-degree of 4. Asserting the
    // exact number pins the traversal's own path-enumeration semantics, which is precisely the
    // property `parity.py` then compares against Neo4j's.
    let k = query_keys(&spec, 1, 1)[0];
    let d = spec.edges_per_node as i64;
    assert_eq!(
        scalar(
            db,
            &format!(
                "MATCH (a:Person {{key: {k}}})-[:KNOWS*1..3]->(b:Person) RETURN count(*) AS n"
            )
        ),
        d + d * d + d * d * d,
        "var_len_1_3({k})"
    );

    // --- the skew the generator promises ------------------------------------------------------
    // Low keys must be genuine hubs: key 0's in-degree should far exceed the uniform expectation of
    // `edges_per_node`, otherwise the benchmark has lost its supernode coverage.
    let hub_in = scalar(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person {key: 0}) RETURN count(*) AS n",
    );
    assert!(
        hub_in > spec.edges_per_node as i64 * 4,
        "key 0 should be a hub, in-degree was {hub_in}"
    );

    // Sanity: the distinct neighbour set of a probe node is non-empty and within the generated
    // multiset (multi-edges to one target are permitted by the generator).
    let k = query_keys(&spec, 5, 1)[0];
    let distinct: BTreeSet<u64> = (0..spec.edges_per_node)
        .map(|j| edge_dst(&spec, k, j))
        .collect();
    assert!(!distinct.is_empty());

    database.close().unwrap();
}
