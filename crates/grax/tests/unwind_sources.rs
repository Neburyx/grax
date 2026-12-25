//! `UNWIND` over any expression without an aggregate: the rows it yields, what a write in the same
//! statement leaves unchanged, and the refusal of an anchored `MATCH` that has no index.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use grax::{params, CancellationToken, Database, Value};
use grax_core::ResultCell;
use grax_storage::IndexState;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_db(setup: &[&str], test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unwind-sources").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    for statement in setup {
        db.session()
            .run_statement_controlled(statement, params! {}, &CancellationToken::new(), None)
            .expect("setup");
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
    test(db);
    owned.close().unwrap();
}

fn shown(result: &ResultCell) -> String {
    match result {
        ResultCell::Value(value) => text(value),
        ResultCell::List(items) => {
            let items: Vec<String> = items.iter().map(shown).collect();
            format!("[{}]", items.join(","))
        }
        ResultCell::Node(_) => "node".to_owned(),
        other => format!("{other:?}"),
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Int(i) => i.to_string(),
        Value::Str(s) => s.clone(),
        Value::List(items) => {
            let items: Vec<String> = items.iter().map(text).collect();
            format!("[{}]", items.join(","))
        }
        other => format!("{other:?}"),
    }
}

/// Each row's cells, joined by `|`; an error as its text.
fn run(
    db: &Database,
    statement: &str,
    params: HashMap<String, Value>,
) -> Result<Vec<String>, String> {
    db.session()
        .run(statement, params)
        .map(|result| {
            result
                .rows
                .iter()
                .map(|row| row.iter().map(shown).collect::<Vec<_>>().join("|"))
                .collect()
        })
        .map_err(|error| error.to_string())
}

fn rows(db: &Database, statement: &str) -> Vec<String> {
    run(db, statement, params! {}).unwrap_or_else(|error| panic!("{statement}: {error}"))
}

fn assert_rows(db: &Database, cases: &[(&str, &[&str])]) {
    for (statement, want) in cases {
        assert_eq!(rows(db, statement), *want, "{statement}");
    }
}

#[test]
fn a_written_list_and_other_expressions_yield_their_items() {
    with_db(&["CREATE (:P {name: 'a', tags: ['x', 'y']})"], |db| {
        assert_rows(
            db,
            &[
                ("UNWIND [1, 2, 3] AS x RETURN x", &["1", "2", "3"]),
                ("UNWIND [] AS x RETURN x", &[]),
                ("UNWIND null AS x RETURN x", &[]),
                ("UNWIND [null] AS x RETURN x", &["null"]),
                ("UNWIND 5 AS x RETURN x", &["5"]),
                (
                    "UNWIND [[1, 2], [], 3] AS x RETURN x",
                    &["[1,2]", "[]", "3"],
                ),
                ("UNWIND 1 + 2 AS x RETURN x", &["3"]),
                ("UNWIND 1 / 0 AS x RETURN x", &[]),
                ("UNWIND [1 / 0] AS x RETURN x", &["null"]),
                ("WITH [1, 2] AS l UNWIND l AS x RETURN x", &["1", "2"]),
                ("WITH 7 AS l UNWIND l AS x RETURN x", &["7"]),
                ("WITH 7 AS i UNWIND i.x AS x RETURN x", &[]),
                (
                    "WITH 1 AS a UNWIND [a, a + 1, [a]] AS x RETURN x",
                    &["1", "2", "[1]"],
                ),
                (
                    "MATCH (n:P) WITH n UNWIND n.tags AS t RETURN t",
                    &["x", "y"],
                ),
                (
                    "MATCH (n:P) WITH n UNWIND keys(n) AS k RETURN k ORDER BY k",
                    &["name", "tags"],
                ),
                (
                    "MATCH (n:P) WITH collect(n.name) AS names UNWIND names AS x RETURN x",
                    &["a"],
                ),
                (
                    "MATCH (n:P) WITH collect(n) AS ns UNWIND ns AS m RETURN m.name",
                    &["a"],
                ),
                (
                    "MATCH (n:P) WITH n UNWIND [n, n] AS m WITH m UNWIND m.tags AS t RETURN t",
                    &["x", "y", "x", "y"],
                ),
                (
                    "UNWIND [1, 2] AS x WITH x UNWIND [x, x] AS y RETURN y",
                    &["1", "1", "2", "2"],
                ),
            ],
        );
        assert_eq!(
            run(
                db,
                "UNWIND [$a, 2, $b] AS x RETURN x",
                params! { "a" => Value::Int(1), "b" => Value::Str("z".into()) },
            ),
            Ok(vec!["1".into(), "2".into(), "z".into()])
        );
        assert!(run(db, "UNWIND [$nosuch] AS x RETURN x", params! {}).is_err());
        for statement in [
            "UNWIND count(1) AS x RETURN x",
            "UNWIND [count(1)] AS x RETURN x",
            "MATCH (n) WITH n UNWIND collect(n) AS x RETURN x",
        ] {
            let error = run(db, statement, params! {}).expect_err(statement);
            assert!(error.contains("UNWIND"), "{statement}: {error}");
        }
    });
}

#[test]
fn a_write_does_not_change_the_list_being_read() {
    let setup = ["CREATE (a:P {tags: [1, 2, 3]}), (a)-[:R]->(:Q), (a)-[:R]->(:Q)"];
    let twice = ["1", "2", "3", "1", "2", "3"];
    for statement in [
        // Two input rows for one node: the second reads the list after the first row's items.
        "MATCH (n:P)-[:R]->(:Q) WITH n UNWIND n.tags AS t SET n.tags = [t + 10] RETURN t",
        "MATCH (n:P)-[:R]->(:Q) WITH n, n.tags AS l UNWIND l AS t SET n.tags = [t + 10] RETURN t",
        "MATCH (n:P)-[:R]->(:Q) WITH n UNWIND n.tags AS t REMOVE n.tags RETURN t",
    ] {
        with_db(&setup, |db| {
            assert_eq!(rows(db, statement), twice, "{statement}");
        });
    }
    with_db(&setup, |db| {
        assert_rows(
            db,
            &[
                (
                    "MATCH (n:P) WITH n, n.tags AS l UNWIND [l, l] AS c SET n.tags = [0] RETURN c",
                    &["[1,2,3]", "[1,2,3]"],
                ),
                ("MATCH (n:P) RETURN n.tags", &["[0]"]),
                // A later part reads what an earlier one wrote.
                (
                    "MATCH (n:P) SET n.tags = [4, 5] WITH n UNWIND n.tags AS t RETURN t",
                    &["4", "5"],
                ),
            ],
        );
    });
}

#[test]
fn unwound_nodes_can_be_written() {
    with_db(&["CREATE (:P {n: 1})-[:R]->(:Q {n: 2})"], |db| {
        rows(
            db,
            "MATCH (a:P)-[:R]->(b:Q) WITH a, b UNWIND [a, b] AS x SET x.seen = x.n",
        );
        assert_eq!(
            rows(db, "MATCH (n) RETURN n.seen ORDER BY n.seen"),
            ["1", "2"]
        );
    });
}

#[test]
fn a_value_that_cannot_be_computed_fails_a_writing_statement() {
    with_db(&[], |db| {
        for statement in [
            "UNWIND [1, 1 / 0] AS x CREATE (:A {x: x})",
            "UNWIND 1 / 0 AS x CREATE (:A {x: x})",
            "UNWIND 'a' - 1 AS x CREATE (:A {x: x})",
            "WITH 7 AS i UNWIND i.x AS x CREATE (:A {x: x})",
        ] {
            run(db, statement, params! {}).expect_err(statement);
            assert_eq!(rows(db, "MATCH (n) RETURN count(n)"), ["0"], "{statement}");
        }
    });
}

#[test]
fn an_unwound_value_finds_nodes_through_an_index() {
    with_db(
        &[
            "CREATE (:Person {name: 'a', age: 1}), (:Person {name: 'b', age: 2})",
            "CREATE INDEX ON :Person(name)",
        ],
        |db| {
            assert_rows(
                db,
                &[(
                    "UNWIND ['b', 'a', 'none'] AS n MATCH (p:Person {name: n}) RETURN p.age",
                    &["2", "1"],
                )],
            );
        },
    );
}

#[test]
fn an_unwound_value_without_an_index_names_the_missing_index() {
    with_db(&["CREATE (:Person {name: 'a', age: 1})"], |db| {
        for (statement, index) in [
            (
                "UNWIND ['a'] AS n MATCH (p:Person {name: n}) RETURN p",
                ":Person(name)",
            ),
            (
                "UNWIND ['a'] AS n MATCH (p:Person) WHERE p.name = n RETURN p",
                ":Person(name)",
            ),
            (
                "UNWIND ['a'] AS n MATCH (p:Ghost {name: n}) RETURN p",
                ":Ghost(name)",
            ),
            (
                "UNWIND ['a'] AS n MATCH (p:Person {nickname: n}) RETURN p",
                ":Person(nickname)",
            ),
            (
                "WITH 'a' AS n MATCH (p:Person {name: n}) RETURN p",
                ":Person(name)",
            ),
        ] {
            let error = run(db, statement, params! {}).expect_err(statement);
            assert!(
                error.contains("index") && error.contains(index),
                "{statement}: {error}"
            );
        }
    });
}

#[test]
fn the_missing_index_error_names_only_what_an_index_would_serve() {
    with_db(
        &["CREATE (:A {k: 1}), (:B {k: 1}), (:P {name: 'a'})"],
        |db| {
            let two = "UNWIND [1] AS x MATCH (a:A {k: x}) MATCH (b:B {k: x}) CREATE (a)-[:R]->(b)";
            let error = run(db, two, params! {}).expect_err(two);
            assert!(
                error.contains(":A(k)") && !error.contains(":B(k)"),
                "one node at a time: {error}"
            );
            let other = "WITH 'a' AS k UNWIND [1] AS x MATCH (p:P {nokey: k}) RETURN p";
            let error = run(db, other, params! {}).expect_err(other);
            assert!(!error.contains("nokey"), "no index would serve it: {error}");
        },
    );
}
