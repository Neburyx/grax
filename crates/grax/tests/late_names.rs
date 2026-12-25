//! A later part of a statement reads what an earlier part wrote, by whatever name and through
//! whatever value carries it, and a variable-length relationship of length zero needs no
//! relationship type to exist.

use std::time::{Duration, Instant};

use grax::{params, CancellationToken, Database, Value};
use grax_core::ResultCell;
use grax_storage::IndexState;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_store(setup: &[&str], check: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("late-names").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    for statement in setup {
        db.session()
            .run_statement_controlled(statement, params! {}, &CancellationToken::new(), None)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    let started = Instant::now();
    while db
        .indexes()
        .expect("indexes")
        .value()
        .iter()
        .any(|index| index.state != IndexState::Online)
    {
        assert!(started.elapsed() < Duration::from_secs(60), "index build");
        std::thread::sleep(Duration::from_millis(5));
    }
    check(db);
    owned.close().unwrap();
}

fn integers(rows: &[Vec<ResultCell>]) -> Vec<i64> {
    let mut values: Vec<i64> = rows
        .iter()
        .map(|row| match row.first() {
            Some(ResultCell::Value(Value::Int(value))) => *value,
            other => panic!("not an integer: {other:?}"),
        })
        .collect();
    values.sort_unstable();
    values
}

fn column(db: &Database, statement: &str) -> Result<Vec<i64>, String> {
    let result = db.session().run(statement, params! {});
    result.map(|r| integers(&r.rows)).map_err(|e| e.to_string())
}

/// Each statement, over auto-commit and over an explicit transaction, returns `expected` and leaves
/// `check` returning `stored`.
fn each(setup: &[&str], cases: &[(&str, &[i64], &str, &[i64])]) {
    let mut wrong = Vec::new();
    for explicit in [false, true] {
        for &(statement, expected, check, stored) in cases {
            with_store(setup, |db| {
                let got = if explicit {
                    let mut tx = db.begin_write().unwrap();
                    let got = tx
                        .run(statement, params! {})
                        .map(|r| integers(&r.rows))
                        .map_err(|e| e.to_string());
                    if got.is_ok() {
                        tx.commit().expect("commit");
                    }
                    got
                } else {
                    column(db, statement)
                };
                let after = column(db, check);
                if got.as_deref() != Ok(expected) || after.as_deref() != Ok(stored) {
                    wrong.push(format!(
                        "explicit={explicit} {got:?} {after:?} :: {statement}"
                    ));
                }
            });
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const LOOKUP: &[&str] = &[
    "CREATE INDEX ON :Q(k)",
    "CREATE (:P {id: 1, k: 5})-[:R {w: 5}]->(:T), (:Q {k: 5})",
];
const SEEN: &str = "MATCH (b:Q {seen: true}) RETURN b.k";

#[test]
fn a_lookup_reads_a_property_the_statement_wrote_first() {
    each(
        LOOKUP,
        &[
            (
                "MATCH (a:P) SET a.fresh = 5 WITH a MATCH (b:Q {k: a.fresh}) SET b.seen = true RETURN b.k",
                &[5],
                SEEN,
                &[5],
            ),
            (
                "MATCH (a:P) SET a.fresh = 5 WITH a MATCH (b:Q) WHERE b.k = a.fresh SET b.seen = true RETURN b.k",
                &[5],
                SEEN,
                &[5],
            ),
            (
                "CREATE (a:N {fresh: 5}) WITH a MATCH (b:Q {k: a.fresh}) SET b.seen = true RETURN b.k",
                &[5],
                SEEN,
                &[5],
            ),
            (
                "MATCH (a:P) SET a.fresh = 5 WITH max(a) AS x MATCH (b:Q {k: x.fresh}) SET b.seen = true RETURN b.k",
                &[5],
                SEEN,
                &[5],
            ),
            (
                "MATCH (a:P) SET a.other = 5 WITH a MATCH (b:Q {k: a.nowhere}) SET b.seen = true RETURN b.k",
                &[],
                "MATCH (a:P {other: 5}) RETURN a.id",
                &[1],
            ),
        ],
    );
}

#[test]
fn a_lookup_reads_through_an_entity_a_function_returned() {
    let mut cases = Vec::new();
    let statements: Vec<String> = [
        "MATCH (a:P) WITH a AS x",
        "MATCH (a:P) WITH max(a) AS x",
        "MATCH (a:P) WITH min(a) AS x",
        "MATCH (a:P) WITH coalesce(a) AS x",
    ]
    .iter()
    .map(|head| format!("{head} MATCH (b:Q {{k: x.k}}) SET b.seen = true RETURN b.k"))
    .chain(
        ["max", "min", "coalesce"].iter().map(|function| {
            format!(
                "MATCH (:P)-[r:R]->() WITH {function}(r) AS x MATCH (b:Q {{k: x.w}}) SET b.seen = true RETURN b.k"
            )
        }),
    )
    .collect();
    for statement in &statements {
        cases.push((statement.as_str(), &[5][..], SEEN, &[5][..]));
    }
    each(LOOKUP, &cases);
}

/// `CHILD` is a type the store does not hold.
const ZERO: &[&str] = &["CREATE (:P {id: 1})-[:OTHER]->(:P {id: 2})"];
const HIT: &str = "MATCH (n:P {seen: true}) RETURN n.id";

#[test]
fn a_zero_length_match_needs_no_relationship_type() {
    let mut cases: Vec<(String, &[i64], &str, &[i64])> = Vec::new();
    for range in ["*0", "*0..", "*0..3", "*0..0"] {
        cases.push((
            format!("MATCH (a:P {{id: 1}})-[:CHILD{range}]->(b) SET b.seen = true RETURN b.id"),
            &[1],
            HIT,
            &[1],
        ));
    }
    for pattern in [
        "(a:P {id: 1})<-[:CHILD*0..]-(b)",
        "(a:P {id: 1})-[:CHILD*0..]-(b)",
        "(b)<-[:CHILD*0..]-(a:P {id: 1})",
        "(a:P {id: 1})-[:CHILD*0..]->(b:P)",
        "(a:P {id: 1})-[:CHILD*0..]->(b), (b)-[:CHILD*0..]->(a)",
    ] {
        cases.push((
            format!("MATCH {pattern} SET b.seen = true RETURN b.id"),
            &[1],
            HIT,
            &[1],
        ));
    }
    for pattern in [
        "(a:P {id: 1})-[:CHILD*0..]->(b:Nowhere)",
        "(a:P {id: 1})-[:CHILD*1..3]->(b)",
        "(a:P {id: 1})-[:CHILD*..3]->(b)",
        "(a:P {id: 1})-[:CHILD]->(b)",
    ] {
        cases.push((
            format!("MATCH {pattern} SET b.seen = true RETURN b.id"),
            &[],
            HIT,
            &[],
        ));
    }
    // The pattern goes on from the node the empty range ends on.
    cases.push((
        "MATCH (a:P {id: 1})-[:CHILD*0..3]->(b)-[:OTHER]->(c) SET b.seen = true RETURN c.id"
            .to_owned(),
        &[2],
        HIT,
        &[1],
    ));
    cases.push((
        "MATCH (a:P {id: 1})-[:CHILD*0..]->(b) DETACH DELETE b RETURN 1".to_owned(),
        &[1],
        "MATCH (n:P) RETURN n.id",
        &[2],
    ));
    let cases: Vec<_> = cases
        .iter()
        .map(|(statement, rows, check, stored)| (statement.as_str(), *rows, *check, *stored))
        .collect();
    each(ZERO, &cases);
}
