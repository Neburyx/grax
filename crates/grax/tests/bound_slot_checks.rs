//! What a pattern says about a variable that is already bound applies to it: the labels of a node
//! carried by `WITH`, and the node a second relationship closes on.

use std::time::{Duration, Instant};

use grax::{params, CancellationToken, Database, Value};
use grax_core::ResultCell;
use grax_storage::IndexState;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn run(db: &Database, statement: &str) {
    db.session()
        .run_statement_controlled(statement, params! {}, &CancellationToken::new(), None)
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
}

/// The integers `statement` returns in its first column, sorted.
fn column(db: &Database, statement: &str) -> Result<Vec<i64>, String> {
    let result = db
        .session()
        .run(statement, params! {})
        .map_err(|e| e.to_string())?;
    let mut values: Vec<i64> = result
        .rows
        .iter()
        .map(|row| {
            let text = format!("{:?}", row);
            match row.first() {
                Some(ResultCell::Value(Value::Int(value))) => *value,
                _ => panic!("not an integer: {text}"),
            }
        })
        .collect();
    values.sort_unstable();
    Ok(values)
}

fn with_store(setup: &[&str], indexed: bool, check: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("bound-slot-checks").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    if indexed {
        run(db, "CREATE INDEX ON :K(k)");
    }
    for statement in setup {
        run(db, statement);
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

const LABELLED: &[&str] = &[
    "CREATE (:P {n: 1})-[:R {w: 1}]->(:T {m: 10})",
    "CREATE (:P:Q {n: 2})-[:R {w: 2}]->(:T {m: 20})",
    "CREATE (:P {n: 3})-[:R {w: 3}]->(:T {m: 30})",
];

#[test]
fn a_label_on_a_carried_node_filters_the_rows() {
    let cases: &[(&str, &[i64])] = &[
        ("MATCH (a:P) WITH a MATCH (a:Q) RETURN a.n", &[2]),
        ("MATCH (a) WITH a MATCH (a:P:Q) RETURN a.n", &[2]),
        ("MATCH (a:P) WITH a MATCH (a:Q:P) RETURN a.n", &[2]),
        ("MATCH (a:P) WITH a MATCH (a:Nowhere) RETURN a.n", &[]),
        ("MATCH (a:P) WITH a MATCH (a:Q:Nowhere) RETURN a.n", &[]),
        ("MATCH (a:P) WITH a MATCH (a:T) RETURN a.n", &[]),
        ("MATCH (a:P) WITH a MATCH (a:Q {n: 2}) RETURN a.n", &[2]),
        ("MATCH (a:P) WITH a MATCH (a:Q {n: 1}) RETURN a.n", &[]),
        (
            "MATCH (a:P) WITH a MATCH (a:Q) WHERE a.n < 3 RETURN a.n",
            &[2],
        ),
        ("MATCH (a:P) WITH a MATCH (a), (a:Q) RETURN a.n", &[2]),
        ("MATCH (a:P) WITH a MATCH (a:Q)-[:R]->(t) RETURN t.m", &[20]),
        (
            "MATCH (a:P) WITH a MATCH (a)-[:R {w: 2}]->(t:T) RETURN a.n",
            &[2],
        ),
        (
            "MATCH (a:P) WITH a MATCH (t:T)<-[:R]-(a:Q) RETURN t.m",
            &[20],
        ),
        (
            "MATCH (a:P) WITH a MATCH (t)<-[:R]-(a), (a:Q) RETURN t.m",
            &[20],
        ),
        (
            "MATCH (a:P)-[:R]->(t) WITH a, t MATCH (a)-[:R]->(t:Q) RETURN a.n",
            &[],
        ),
        (
            "MATCH (a:P)-[:R]->(t) WITH a, t MATCH (a:Q)-[:R]->(t) RETURN a.n",
            &[2],
        ),
        (
            "MATCH (a:P)-[:R]->(t) WITH a, t MATCH (t:T)<-[:R*1..2]-(a:Q) RETURN a.n",
            &[2],
        ),
        (
            "MATCH (a:P) WITH a MATCH (a:Q)-[:R*1..2]->(t) RETURN t.m",
            &[20],
        ),
    ];
    with_store(LABELLED, false, |db| {
        let wrong: Vec<String> = cases
            .iter()
            .filter_map(|(statement, expected)| {
                let got = column(db, statement);
                (got.as_deref() != Ok(*expected)).then(|| format!("{got:?} :: {statement}"))
            })
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

#[test]
fn a_write_through_a_carried_node_reaches_only_the_labelled_ones() {
    let cases: &[(&str, &str, &[i64])] = &[
        ("SET a.x = 1", "MATCH (a:P {x: 1}) RETURN a.n", &[2]),
        ("SET a:Marked", "MATCH (a:Marked) RETURN a.n", &[2]),
        ("REMOVE a:P", "MATCH (a:P) RETURN a.n", &[1, 3]),
        ("DETACH DELETE a", "MATCH (a:P) RETURN a.n", &[1, 3]),
    ];
    for (write, check, expected) in cases {
        with_store(LABELLED, false, |db| {
            run(db, &format!("MATCH (a:P) WITH a MATCH (a:Q) {write}"));
            assert_eq!(column(db, check).as_deref(), Ok(*expected), "{write}");
        });
    }
    with_store(
        &["CREATE (:P {n: 1}), (:P:Q {n: 2}), (:P {n: 3})"],
        false,
        |db| {
            run(db, "MATCH (a:P) WITH a MATCH (a:Q) DELETE a");
            let left = column(db, "MATCH (a:P) RETURN a.n");
            assert_eq!(left.as_deref(), Ok(&[1, 3][..]));
        },
    );
}

const CLOSING: &[&str] = &[
    "CREATE (a:K {k: 5})-[:R]->(:K {k: 6, other: 2}), (a)-[:S]->(:K {k: 6, other: 1})",
    "CREATE (c:K {k: 7})-[:R]->(d:K {k: 8, other: 3}), (c)-[:S]->(d), (d)-[:L]->(d)",
    "CREATE (:K {k: 8, other: 4})",
];

#[test]
fn a_second_relationship_closes_on_the_same_node() {
    let cases: &[(&str, &[i64])] = &[
        (
            "MATCH (b:K {k: 6})<-[:R]-(a:K {k: 5})-[:S]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (a:K {k: 5})-[:S]->(b:K {k: 6}), (a)-[:R]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (b:K {k: 6})<-[:R]-(a:K {k: 5}), (a)-[:S]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (b:K {k: 6})<-[:R*1..2]-(a:K {k: 5})-[:S]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (b:K {k: 6})<-[:R]-(a:K {k: 5})-[:S*1..2]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (b:K {k: 8})<-[:R]-(a:K {k: 7})-[:S]->(b) RETURN b.other",
            &[3],
        ),
        (
            "MATCH (a:K {k: 7})-[:S]->(b:K {k: 8}), (a)-[:R]->(b) RETURN b.other",
            &[3],
        ),
        (
            "MATCH (b:K {k: 8})<-[:R*1..2]-(a:K {k: 7})-[:S]->(b) RETURN b.other",
            &[3],
        ),
        (
            "MATCH (b:K {k: 8})<-[:R]-(a:K {k: 7})-[:S*1..2]->(b) RETURN b.other",
            &[3],
        ),
        (
            "MATCH (b:K {k: 8})-[:S]->(a:K {k: 7})-[:R]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (b:K {k: 8})<-[:R]-(a:K {k: 7})-[:L]->(b) RETURN b.other",
            &[],
        ),
        (
            "MATCH (b:K {k: 8})-[:L]->(b), (a:K {k: 7})-[:R]->(b) RETURN b.other",
            &[3],
        ),
        (
            "MATCH (a:K {k: 7})-[:R]->(b:K {k: 8}), (b)-[:L]->(b) RETURN b.other",
            &[3],
        ),
        (
            "MATCH (a:K {k: 7})-[:R]->(b:K {k: 8}), (b)-[:L*1..1]->(b) RETURN b.other",
            &[3],
        ),
    ];
    let mut wrong = Vec::new();
    for indexed in [false, true] {
        with_store(CLOSING, indexed, |db| {
            for (statement, expected) in cases {
                let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    column(db, statement)
                }))
                .unwrap_or_else(|_| Err("panicked".to_owned()));
                if got.as_deref() != Ok(*expected) {
                    wrong.push(format!("indexed={indexed} {got:?} :: {statement}"));
                }
            }
        });
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `b` is reached from `a` over `S` only, so no `R` leads to it and nothing matches.
const UNTIED: &[&str] =
    &["CREATE (a:K {k: 1})-[:R]->(:K {k: 2, n: 1}), (a)-[:S]->(:K {k: 2, n: 2})"];

#[test]
fn a_write_through_a_closing_relationship_reaches_only_matched_nodes() {
    let pattern = "MATCH (b:K {k: 2})<-[:R]-(a:K {k: 1})-[:S]->(b)";
    let mut wrong = Vec::new();
    for indexed in [false, true] {
        for write in [
            "SET b.x = 1",
            "SET a.x = 1",
            "DELETE b",
            "DETACH DELETE b",
            "DETACH DELETE a",
        ] {
            with_store(UNTIED, indexed, |db| {
                let result = db.session().run(&format!("{pattern} {write}"), params! {});
                let nodes = column(db, "MATCH (n:K) RETURN n.k");
                let changed = column(db, "MATCH (n:K {x: 1}) RETURN n.k");
                if result.is_err()
                    || nodes.as_deref() != Ok(&[1, 2, 2][..])
                    || changed.as_deref().is_ok_and(|c| !c.is_empty())
                {
                    wrong.push(format!(
                        "indexed={indexed} {write}: {:?} nodes={nodes:?} changed={changed:?}",
                        result.map(|_| ()).map_err(|e| e.to_string())
                    ));
                }
            });
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Each match is counted once.
#[test]
fn a_closing_relationship_does_not_repeat_rows() {
    let setup: &[&str] = &[
        "CREATE (a:K {k: 1})-[:R]->(b:K {k: 2}), (a)-[:S]->(b), (a)-[:S]->(:K {k: 2}), \
         (a)-[:S]->(:K {k: 2})",
    ];
    for indexed in [false, true] {
        with_store(setup, indexed, |db| {
            for pattern in [
                "MATCH (b:K {k: 2})<-[:R]-(a:K {k: 1})-[:S]->(b)",
                "MATCH (b:K {k: 2})<-[:R]-(a:K {k: 1})-[:S*1..2]->(b)",
                "MATCH (b:K {k: 2})<-[:R*1..2]-(a:K {k: 1})-[:S]->(b)",
                "MATCH (b:K {k: 2})<-[:R]-(a:K {k: 1}), (a)-[:S]->(b)",
            ] {
                let got = column(db, &format!("{pattern} RETURN count(*)"));
                assert_eq!(got.as_deref(), Ok(&[1][..]), "indexed={indexed} {pattern}");
            }
        });
    }
}

/// A relationship variable cannot be matched a second time, so nothing said about it is dropped.
#[test]
fn a_carried_relationship_cannot_be_matched_again() {
    with_store(LABELLED, false, |db| {
        for statement in [
            "MATCH (a)-[r:R]->(b) WITH r MATCH (x)-[r:Other]->(y) RETURN x.n",
            "MATCH (a)-[r:R]->(b) WITH r MATCH (x)-[r {w: 9}]->(y) RETURN x.n",
            "MATCH (a)-[r:R]->(b) WITH a MATCH (a) CREATE (a:Q)-[:R]->(:T)",
        ] {
            assert!(column(db, statement).is_err(), "{statement}");
        }
    });
}
