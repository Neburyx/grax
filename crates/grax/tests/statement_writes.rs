//! Every write of a statement runs, whatever the later parts of the statement pull or skip, and
//! later parts see it. Each case reads the store back after the commit, over auto-commit and over an
//! explicit write transaction.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use grax::{params, CancellationToken, Database, Value};
use grax_core::{PublicPlanNode, StatementOutcome};
use grax_storage::IndexState;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[derive(Clone, Copy, Debug)]
enum Mode {
    AutoCommit,
    Transaction,
}

const MODES: [Mode; 2] = [Mode::AutoCommit, Mode::Transaction];

const SEED: &str = "CREATE (:P {n: 1, x: 0, k: 1})-[:R]->(:Q {n: 9})";

/// The parameters the statements below name.
fn params_for(statement: &str) -> HashMap<String, Value> {
    let mut params = HashMap::new();
    for (name, value) in [
        ("zero", Value::Int(0)),
        ("none", Value::List(Vec::new())),
        ("two", Value::List(vec![Value::Int(1), Value::Int(2)])),
    ] {
        if statement.contains(&format!("${name}")) {
            params.insert(name.to_owned(), value);
        }
    }
    params
}

/// The whole stored graph, rendered.
fn dump(db: &Database) -> String {
    let nodes = db
        .session()
        .run("MATCH (n) RETURN n", params! {})
        .expect("read nodes");
    let edges = db
        .session()
        .run("MATCH (a)-[r]->(b) RETURN a, r, b", params! {})
        .expect("read relationships");
    // Every fresh store has its own id; leave it out so that two stores compare.
    let id = format!("db: {:?}, ", db.database_id());
    let mut lines: Vec<String> = nodes
        .rows
        .iter()
        .chain(&edges.rows)
        .map(|row| format!("{row:?}").replace(&id, ""))
        .collect();
    lines.sort();
    lines.join("\n")
}

/// An index is built after `CREATE INDEX` returns; a statement planned before then scans.
fn wait_for_indexes(db: &Database) {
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
}

/// Runs `setup`, then `statement` in `mode` on a fresh store. Returns the row count, or the error,
/// and the committed graph.
fn run_on_fresh(mode: Mode, setup: &[&str], statement: &str) -> (Result<usize, String>, String) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("statement-writes").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    for prior in setup {
        db.session()
            .run_statement_controlled(prior, params! {}, &CancellationToken::new(), None)
            .expect("setup");
    }
    wait_for_indexes(db);
    let params = params_for(statement);
    let rows = match mode {
        Mode::AutoCommit => db
            .session()
            .run(statement, params)
            .map(|r| r.rows.len())
            .map_err(|e| e.to_string()),
        Mode::Transaction => {
            let mut tx = db.begin_write().unwrap();
            let rows = tx
                .run(statement, params)
                .map(|r| r.rows.len())
                .map_err(|e| e.to_string());
            if rows.is_ok() {
                tx.commit().expect("commit");
            }
            rows
        }
    };
    let graph = dump(db);
    owned.close().unwrap();
    (rows, graph)
}

/// Writing statement bodies, each leaving `a` bound.
const WRITES: &[&str] = &[
    "MATCH (a:P) SET a.x = 1",
    "MATCH (a:P) SET a:Extra",
    "MATCH (a:P) REMOVE a.x",
    "MATCH (a:P) CREATE (:Made {n: a.n})",
    "CREATE (a:P {n: 7})",
    "UNWIND $two AS i CREATE (a:U {n: i})",
    "MATCH (a:P)-[r:R]->(q) DELETE r",
    "MATCH (a:P)-[:R]->(q) DETACH DELETE q",
    "MATCH (a:P) SET a.x = 1 CREATE (:Made)",
    "MATCH (a:P) SET a.x = 1 WITH a CREATE (:Made {n: a.x})",
];

/// Tails after a write, each of which returns no row.
const TAILS: &[&str] = &[
    "RETURN a LIMIT 0",
    "RETURN a LIMIT $zero",
    "RETURN a SKIP 100",
    "RETURN a ORDER BY a.n LIMIT 0",
    "RETURN DISTINCT a LIMIT 0",
    "RETURN count(a) LIMIT 0",
    "WITH a LIMIT 0 RETURN a",
    "WITH a SKIP 100 RETURN a",
    "WITH a WHERE false RETURN a",
    "WITH a UNWIND $none AS u RETURN u",
    "WITH a MATCH (a)-[:NOSUCH]->(b) RETURN b",
    "WITH a MATCH (a:NoSuch) RETURN a",
    "WITH a MATCH (a {nosuch: 1}) RETURN a",
    "WITH a MATCH (a)-[:NOSUCH]->(b) RETURN b LIMIT 0",
    "WITH a MATCH (a)-[*3..2]->(b) RETURN b",
    "WITH a MATCH (a)-[:R*1..0]->(b) RETURN b",
    "WITH a UNWIND $two AS u RETURN u LIMIT 0",
    "WITH count(*) AS c WHERE false RETURN c",
    "WITH a LIMIT 0 MATCH (a)-[:R]->(b) RETURN b",
];

/// The same write stores the same graph with a tail that returns nothing as with no tail.
#[test]
fn a_tail_that_returns_nothing_does_not_change_what_is_stored() {
    let mut wrong = Vec::new();
    for mode in MODES {
        for write in WRITES {
            let (plain, expected) = run_on_fresh(mode, &[SEED], write);
            assert!(plain.is_ok(), "{mode:?} {write}: {plain:?}");
            let (_, untouched) = run_on_fresh(mode, &[SEED], "MATCH (n:P) RETURN n");
            assert_ne!(expected, untouched, "the write changes the graph: {write}");
            for tail in TAILS {
                let statement = format!("{write} {tail}");
                let (rows, stored) = run_on_fresh(mode, &[SEED], &statement);
                match rows {
                    Ok(0) if stored == expected => {}
                    Ok(n) => wrong.push(format!(
                        "{mode:?} rows={n} stored={} :: {statement}",
                        stored == expected
                    )),
                    Err(e) => wrong.push(format!("{mode:?} {e} :: {statement}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Statements whose later part reads what an earlier part wrote: the rows returned, and a read-back
/// that must count one.
#[test]
fn a_later_part_sees_what_an_earlier_part_wrote() {
    let index: &[&str] = &[SEED, "CREATE INDEX ON :P(k)"];
    let cases: &[(&[&str], &str)] = &[
        (
            &[],
            "CREATE (a:Z)-[:NEWTYPE]->(b:Z) WITH a MATCH (a)-[:NEWTYPE]->(c) RETURN c",
        ),
        (
            &[SEED],
            "MATCH (a:P) SET a:NewLabel WITH a MATCH (a:NewLabel) RETURN a",
        ),
        (
            &[SEED],
            "MATCH (a:P) SET a.fresh = 1 WITH a MATCH (a {fresh: 1}) RETURN a",
        ),
        (
            &[SEED],
            "MATCH (a:P) SET a.fresh = 1 WITH a WHERE a.fresh = 1 RETURN a",
        ),
        (
            &[SEED],
            "MATCH (a:P) SET a.x = 1 WITH a MATCH (a {x: 1}) RETURN a",
        ),
        (index, "MATCH (a:P) SET a.k = 5 WITH a MATCH (b:P {k: a.k}) RETURN b"),
        (index, "CREATE (a:P {k: 5}) WITH a MATCH (b:P {k: a.k}) RETURN b"),
        (index, "MATCH (q:Q) CREATE (:P {k: 5})-[:R]->(q) WITH q MATCH (q)<-[:R]-(b:P {k: 5}) RETURN b"),
        (index, "MATCH (q:Q) CREATE (:P {k: 5})-[:R]->(q) WITH q MATCH (q)<-[:R*1..2]-(b:P {k: 5}) RETURN b"),
        (&[SEED], "MATCH (a:P) CREATE (a)-[:S]->(:T {new: 1}) WITH a MATCH (a)-[:S]->(t:T {new: 1}) RETURN t"),
        (&[SEED], "MATCH (a:P) SET a += {added: 2} WITH a MATCH (a {added: 2}) RETURN a"),
        // The count is taken after the first write and before the second.
        (
            index,
            "CREATE (a:P {k: 0}) WITH a MATCH (a)-[:NOSUCH]->(b) WITH count(b) AS c MATCH (x:P {k: c}) SET x.seen = 1 RETURN x",
        ),
    ];
    let mut wrong = Vec::new();
    for mode in MODES {
        for (setup, statement) in cases {
            let (rows, _) = run_on_fresh(mode, setup, statement);
            if rows != Ok(1) {
                wrong.push(format!(
                    "{mode:?} indexed={} rows={rows:?} :: {statement}",
                    setup.len() == 2
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A statement that fails or is refused in a later part stores nothing.
#[test]
fn a_statement_that_fails_after_a_write_stores_nothing() {
    for mode in MODES {
        let (_, seeded) = run_on_fresh(mode, &[SEED], "MATCH (n:P) RETURN n");
        for statement in [
            "MATCH (a:P) SET a.x = 1 WITH a UNWIND 'x' - a.n AS u RETURN u",
            "MATCH (a:P) SET a.x = 1 RETURN a LIMIT -1",
            // Refused while the statement is compiled, after its write clause.
            "MATCH (a:P) SET a.x = 1 WITH a MATCH (a)-[r:R*1..2 {n: 1}]->(b) RETURN b",
        ] {
            let (rows, stored) = run_on_fresh(mode, &[SEED], statement);
            assert!(rows.is_err(), "{mode:?} {statement}: {rows:?}");
            assert_eq!(stored, seeded, "{mode:?} {statement}");
        }
    }
}

#[test]
fn explain_writes_nothing_and_profile_writes() {
    let (_, seeded) = run_on_fresh(Mode::AutoCommit, &[SEED], "MATCH (n:P) RETURN n");
    let (_, written) = run_on_fresh(Mode::AutoCommit, &[SEED], "MATCH (a:P) SET a.x = 1");
    for tail in [
        "RETURN a LIMIT 0",
        "WITH a MATCH (a)-[:NOSUCH]->(b) RETURN b",
    ] {
        for (prefix, expected) in [("EXPLAIN", &seeded), ("PROFILE", &written)] {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("statement-writes-plan").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            db.session().run(SEED, params! {}).unwrap();
            let statement = format!("{prefix} MATCH (a:P) SET a.x = 1 {tail}");
            db.session()
                .run_statement_controlled(&statement, params! {}, &CancellationToken::new(), None)
                .expect("plan statement");
            assert_eq!(&dump(db), expected, "{statement}");
            owned.close().unwrap();
        }
    }
}

/// Each row is what a statement returns and how many rows a second statement counts after it.
#[test]
fn writes_run_once_in_clause_order_over_the_rows_that_reach_them() {
    let setup: &[&str] = &["CREATE (:P {n: 1}), (:P {n: 2}), (:P {n: 2})"];
    let cases: &[(&str, Option<usize>, &str, usize)] = &[
        // A write whose rows are also returned runs once.
        (
            "MATCH (a:P) CREATE (m:Made {n: a.n}) RETURN m",
            Some(3),
            "MATCH (m:Made) RETURN m",
            3,
        ),
        (
            "CREATE (m:Made) RETURN m LIMIT 1",
            Some(1),
            "MATCH (m:Made) RETURN m",
            1,
        ),
        // A later write sees the earlier one.
        (
            "MATCH (a:P) SET a.x = a.n SET a.y = a.x + 1 RETURN a LIMIT 0",
            Some(0),
            "MATCH (a:P) WHERE a.y = a.n + 1 RETURN a",
            3,
        ),
        // A write after a narrowing `WITH` acts on those rows only.
        (
            "MATCH (a:P) SET a.x = 1 WITH a LIMIT 1 CREATE (:Made) WITH a RETURN a LIMIT 0",
            Some(0),
            "MATCH (m:Made) RETURN m",
            1,
        ),
        (
            "MATCH (a:P) SET a.x = 1 WITH a WHERE a.n = 2 CREATE (:Made)",
            None,
            "MATCH (m:Made) RETURN m",
            2,
        ),
        (
            "MATCH (a:P) SET a.x = 1 WITH DISTINCT a.n AS n CREATE (:Made {n: n})",
            None,
            "MATCH (m:Made) RETURN m",
            2,
        ),
        (
            "MATCH (a:P) SET a.x = 1 WITH count(a) AS c CREATE (:Made {n: c})",
            None,
            "MATCH (m:Made {n: 3}) RETURN m",
            1,
        ),
        // A name no part writes matches nothing; the writes stay.
        (
            "CREATE (a:Made)-[:NEWTYPE]->(:Made) WITH a MATCH (a)-[:OTHER]->(c) RETURN c",
            Some(0),
            "MATCH (m:Made) RETURN m",
            2,
        ),
    ];
    for mode in MODES {
        for &(statement, returned, check, counted) in cases {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("statement-writes-once").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            for prior in setup {
                db.session().run(prior, params! {}).expect("setup");
            }
            let rows = match mode {
                Mode::AutoCommit => db.session().run(statement, params! {}).unwrap().rows.len(),
                Mode::Transaction => {
                    let mut tx = db.begin_write().unwrap();
                    let rows = tx.run(statement, params! {}).unwrap().rows.len();
                    tx.commit().unwrap();
                    rows
                }
            };
            // A statement without `RETURN` has no result rows to count.
            if let Some(returned) = returned {
                assert_eq!(rows, returned, "{mode:?} {statement}");
            }
            let found = db.session().run(check, params! {}).unwrap().rows.len();
            assert_eq!(found, counted, "{mode:?} {statement}");
            owned.close().unwrap();
        }
    }
}

/// Two patterns joined after a write: an indexed lookup on each side, one of them by a value the
/// write stored.
const JOIN_AFTER_WRITE: &str = "MATCH (a:P {k: m.k}), (p:P {k: 1})-[:R]->(q:P {k: 2}) \
                                CREATE (a)-[:S]->(p) RETURN p";

#[test]
fn a_join_after_a_write_reads_what_was_written() {
    let written = "CREATE (m:M {k: 7}), (:P {k: 1})-[:R]->(:P {k: 2}) WITH m";
    // The row `a` matches is stored beforehand, or is written by the statement itself.
    let found_row = ["CREATE (:P {k: 7})", ""];
    let also_writes_it = "CREATE (m:M {k: 7}), (:P {k: 7}), (:P {k: 1})-[:R]->(:P {k: 2}) WITH m";
    let mut wrong = Vec::new();
    for mode in MODES {
        for indexed in [false, true] {
            for (prior, head) in [(found_row[0], written), (found_row[1], also_writes_it)] {
                let authority = TemporaryCleanupAuthority::new(
                    TemporaryDatabaseTarget::reserve("statement-writes-join").unwrap(),
                );
                let owned =
                    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
                        .unwrap();
                let db = owned.handle();
                let index = indexed.then_some("CREATE INDEX ON :P(k)");
                for statement in index
                    .into_iter()
                    .chain((!prior.is_empty()).then_some(prior))
                {
                    db.session()
                        .run_statement_controlled(
                            statement,
                            params! {},
                            &CancellationToken::new(),
                            None,
                        )
                        .expect("setup");
                }
                wait_for_indexes(db);
                let statement = format!("{head} {JOIN_AFTER_WRITE}");
                let rows = match mode {
                    Mode::AutoCommit => db
                        .session()
                        .run(&statement, params! {})
                        .map(|r| r.rows.len()),
                    Mode::Transaction => {
                        let mut tx = db.begin_write().unwrap();
                        let rows = tx.run(&statement, params! {}).map(|r| r.rows.len());
                        if rows.is_ok() {
                            tx.commit().unwrap();
                        }
                        rows
                    }
                };
                let count = |query: &str| db.session().run(query, params! {}).unwrap().rows.len();
                // Without the index the lookup by `m.k` is not supported: nothing is stored.
                let right = match &rows {
                    Ok(rows) => {
                        let edges = count("MATCH (a:P {k: 7})-[:S]->(p:P {k: 1}) RETURN a");
                        indexed && (*rows, edges) == (1, 1)
                    }
                    Err(_) => !indexed && count("MATCH (m:M) RETURN m") == 0,
                };
                if !right {
                    wrong.push(format!(
                        "{mode:?} indexed={indexed} rows={rows:?} :: {statement}"
                    ));
                }
                owned.close().unwrap();
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn node_names(nodes: &[PublicPlanNode], out: &mut Vec<String>) {
    for node in nodes {
        out.push(node.name.clone());
        node_names(&node.children, out);
    }
}

#[test]
fn a_join_after_a_write_seeks_its_index() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("statement-writes-join-plan").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    for statement in [
        "CREATE INDEX ON :P(k)",
        "CREATE (:P {k: 7}), (:P {k: 1})-[:R]->(:P {k: 2}), (:M {k: 0})-[:S]->(:M {k: 0})",
    ] {
        db.session()
            .run_statement_controlled(statement, params! {}, &CancellationToken::new(), None)
            .expect("setup");
    }
    wait_for_indexes(db);
    for prefix in ["EXPLAIN", "PROFILE"] {
        // No node has the value the write stored, so the join finds nothing.
        let statement = format!("{prefix} CREATE (m:M {{k: 99}}) WITH m {JOIN_AFTER_WRITE}");
        let outcome = db
            .session()
            .run_statement_controlled(&statement, params! {}, &CancellationToken::new(), None)
            .expect("plan");
        let StatementOutcome::Plan { plan } = outcome else {
            panic!("expected a plan: {outcome:?}");
        };
        let mut names = Vec::new();
        node_names(&plan.segments, &mut names);
        let count = |name: &str| names.iter().filter(|n| *n == name).count();
        assert_eq!(count("LabelScan") + count("AllNodesScan"), 0, "{names:?}");
        assert_eq!(count("ApplySeek"), 2, "{names:?}");
        assert_eq!(count("ExpandInto"), 0, "{names:?}");
    }
    owned.close().unwrap();
}

fn profiled_rows(nodes: &[PublicPlanNode], name: &str, out: &mut Vec<u64>) {
    for node in nodes {
        if node.name == name {
            out.push(node.profile.as_ref().expect("a profiled node").rows);
        }
        profiled_rows(&node.children, name, out);
    }
}

#[test]
fn profile_counts_each_write_once() {
    for tail in ["RETURN m", "RETURN m LIMIT 0"] {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("statement-writes-profile").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.session()
            .run("CREATE (:P), (:P), (:P)", params! {})
            .unwrap();
        let statement = format!("PROFILE MATCH (a:P) CREATE (m:Made) {tail}");
        let outcome = db
            .session()
            .run_statement_controlled(&statement, params! {}, &CancellationToken::new(), None)
            .expect("profile");
        let StatementOutcome::Plan { plan } = outcome else {
            panic!("expected a plan: {outcome:?}");
        };
        let mut rows = Vec::new();
        profiled_rows(&plan.segments, "Create", &mut rows);
        assert_eq!(rows, [3], "{statement}");
        let made = db
            .session()
            .run("MATCH (m:Made) RETURN m", params! {})
            .unwrap();
        assert_eq!(made.rows.len(), 3, "{statement}");
        owned.close().unwrap();
    }
}
