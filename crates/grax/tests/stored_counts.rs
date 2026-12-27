//! Counts answered from stored totals equal the counts a walk of the graph makes, over random
//! graphs changed both by auto-committed statements and inside an open transaction. The walked
//! form carries the variables through a `WITH`, which keeps the count off the totals.

use grax::{params, CancellationToken, Database, ResultCell, Value};
use grax_core::{PublicPlanNode, StatementOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// A read of totals, and the same question put to a walk.
const PAIRS: [(&str, &str); 10] = [
    (
        "MATCH (n) RETURN count(*)",
        "MATCH (n) WITH n RETURN count(n)",
    ),
    (
        "MATCH (n:A) RETURN count(n) AS c, count(*) AS d",
        "MATCH (n:A) WITH n RETURN count(n) AS c, count(n) AS d",
    ),
    (
        "MATCH (n:B) RETURN count(n)",
        "MATCH (n:B) WITH n RETURN count(n)",
    ),
    (
        "MATCH ()-[r]->() RETURN count(r)",
        "MATCH ()-[r]->() WITH r RETURN count(r)",
    ),
    (
        "MATCH ()<-[r]-() RETURN count(*)",
        "MATCH ()<-[r]-() WITH r RETURN count(r)",
    ),
    (
        "MATCH (a)-[r:R]->(b) RETURN count(a), count(b), count(r), count(*)",
        "MATCH (a)-[r:R]->(b) WITH a, b, r RETURN count(a), count(b), count(r), count(*)",
    ),
    (
        "MATCH ()<-[r:S]-() RETURN DISTINCT count(r)",
        "MATCH ()<-[r:S]-() WITH r RETURN count(r)",
    ),
    (
        "MATCH (n:B) WITH count(*) AS c RETURN c",
        "MATCH (n:B) WITH n WITH count(n) AS c RETURN c",
    ),
    (
        "MATCH (n:A) RETURN count(n) AS c ORDER BY c LIMIT 1",
        "MATCH (n:A) WITH n RETURN count(n) AS c ORDER BY c LIMIT 1",
    ),
    (
        "MATCH (n) RETURN count(n) AS c ORDER BY count(n) SKIP 1",
        "MATCH (n) WITH n RETURN count(n) AS c ORDER BY count(n) SKIP 1",
    ),
];

/// Forms that no total answers.
const WALKED: [&str; 14] = [
    "MATCH ()-[r]-() RETURN count(r)",
    "MATCH (a)-[r]->(a) RETURN count(r)",
    "MATCH (a:A)-[r]->() RETURN count(r)",
    "MATCH ()-[r]->(b:B) RETURN count(r)",
    "MATCH (n:A:B) RETURN count(n)",
    "MATCH (n {k: 1}) RETURN count(n)",
    "MATCH (n) WHERE n.k = 1 RETURN count(n)",
    "MATCH ()-[r {w: 1}]->() RETURN count(r)",
    "MATCH ()-[r]->()-[s]->() RETURN count(*)",
    "MATCH ()-[r*1..2]->() RETURN count(*)",
    "MATCH (n) RETURN count(n.k)",
    "MATCH (n:A) RETURN n.k, count(*)",
    "MATCH (n) RETURN count(*), sum(n.k)",
    "MATCH (n) WITH n MATCH (n) RETURN count(*)",
];

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

fn change(rng: &mut Rng) -> String {
    let (k, j) = (rng.below(6), rng.below(6));
    let ty = ["R", "S"][rng.below(2) as usize];
    let label = ["A", "B"][rng.below(2) as usize];
    let labels = ["", ":A", ":B", ":A:B", ":A:A"][rng.below(5) as usize];
    match rng.below(9) {
        0 => format!("CREATE ({labels} {{k: {k}}})"),
        1 => format!("CREATE ({labels} {{k: {k}}})-[:{ty}]->(:{label} {{k: {j}}})"),
        2 => format!("CREATE (n{labels} {{k: {k}}})-[:{ty}]->(n)"),
        3 => format!("MATCH (n {{k: {k}}}) CREATE (n)-[:{ty}]->(n)"),
        4 => format!("MATCH (n {{k: {k}}}) SET n:{label}"),
        5 => format!("MATCH (n {{k: {k}}}) REMOVE n:{label}"),
        6 => format!("MATCH (n {{k: {k}}}) DETACH DELETE n"),
        7 => format!("MATCH ({{k: {k}}})-[r:{ty}]->() DELETE r"),
        _ => format!("MATCH (n {{k: {k}}}) CREATE (n)-[:{ty}]->(:{label} {{k: {j}}})"),
    }
}

fn integers(rows: Vec<Vec<ResultCell>>) -> Vec<Vec<i64>> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|cell| match cell {
                    ResultCell::Value(Value::Int(i)) => i,
                    other => panic!("not an integer: {other:?}"),
                })
                .collect()
        })
        .collect()
}

fn check(mut run: impl FnMut(&str) -> Vec<Vec<ResultCell>>, after: &str) {
    for (totals, walk) in PAIRS {
        assert_eq!(
            integers(run(totals)),
            integers(run(walk)),
            "{totals} after {after}"
        );
    }
}

fn reserve(name: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap())
}

fn database(name: &str) -> OwnedTemporaryDatabase<Database> {
    OwnedTemporaryDatabase::create(&reserve(name), |path| Database::create(path)).unwrap()
}

fn plan(db: &Database, src: &str) -> Vec<PublicPlanNode> {
    let outcome = db
        .session()
        .run_statement_controlled(src, params! {}, &CancellationToken::new(), None)
        .unwrap();
    match outcome {
        StatementOutcome::Plan { plan } => plan.segments,
        other => panic!("not a plan: {other:?}"),
    }
}

fn says_totals(node: &PublicPlanNode) -> bool {
    node.args
        .iter()
        .any(|a| a.name == "source" && a.value == "stored totals")
        || node.children.iter().any(says_totals)
}

/// Every operator's name, rows and work, in pre-order.
fn operators(nodes: &[PublicPlanNode]) -> Vec<(String, u64, u64)> {
    let mut all = Vec::new();
    for node in nodes {
        let profile = node.profile.as_ref().unwrap();
        all.push((node.name.clone(), profile.rows, profile.work));
        all.extend(operators(&node.children));
    }
    all
}

#[test]
fn totals_agree_with_a_walk_over_random_graphs() {
    for seed in 0..8 {
        let authority = reserve("stored-counts");
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let mut rng = Rng(seed);
        let read = |src: &str| db.session().run(src, params! {}).unwrap().rows;
        check(read, "nothing");
        for _ in 0..25 {
            let statement = change(&mut rng);
            db.session().run(&statement, params! {}).unwrap();
            check(read, &statement);
        }
        for commit in [true, false] {
            let mut tx = db.begin_write().unwrap();
            for _ in 0..15 {
                let statement = change(&mut rng);
                tx.run(&statement, params! {}).unwrap();
                check(|src| tx.run(src, params! {}).unwrap().rows, &statement);
            }
            if commit {
                tx.commit().unwrap();
                check(read, "the commit");
            } else {
                tx.rollback();
                check(read, "the rollback");
            }
        }
        // The second row fails after the first has written.
        db.session()
            .run(
                "UNWIND [1, 0] AS x CREATE (:A {k: 1 / x})-[:R]->(:B)",
                params! {},
            )
            .unwrap_err();
        check(read, "a failed statement");
        drop(owned);
        let reopened =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = reopened.handle();
        check(
            |src| db.session().run(src, params! {}).unwrap().rows,
            "a reopen",
        );
        reopened.close().unwrap();
    }
}

#[test]
fn a_count_inside_a_write_statement_sees_the_transaction() {
    let owned = database("stored-counts-write");
    let db = owned.handle();
    let mut tx = db.begin_write().unwrap();
    tx.run("CREATE (:A)-[:R]->(:A)", params! {}).unwrap();
    let rows = tx
        .run(
            "MATCH (n:A) WITH count(*) AS c CREATE (:Seen) RETURN c",
            params! {},
        )
        .unwrap()
        .rows;
    assert_eq!(integers(rows), [[2]]);
    tx.rollback();
    owned.close().unwrap();
}

#[test]
fn a_label_removed_and_added_again_is_counted_once() {
    let owned = database("stored-counts-relabel");
    let db = owned.handle();
    db.session()
        .run("CREATE (:A {k: 1}), (:A {k: 2})", params! {})
        .unwrap();
    let mut tx = db.begin_write().unwrap();
    let count = "MATCH (n:A) RETURN count(n)";
    for (statement, expected) in [
        ("MATCH (n {k: 1}) REMOVE n:A", 1),
        ("MATCH (n {k: 1}) SET n:A", 2),
        ("MATCH (n {k: 1}) SET n:A", 2),
        ("MATCH (n {k: 1}) REMOVE n:A", 1),
        ("MATCH (n {k: 1}) REMOVE n:A", 1),
        ("MATCH (n {k: 1}) SET n:A", 2),
    ] {
        tx.run(statement, params! {}).unwrap();
        let rows = tx.run(count, params! {}).unwrap().rows;
        assert_eq!(integers(rows), [[expected]], "{statement}");
    }
    tx.commit().unwrap();
    let rows = db.session().run(count, params! {}).unwrap().rows;
    assert_eq!(integers(rows), [[2]]);
    owned.close().unwrap();
}

#[test]
fn an_unknown_label_or_type_counts_nothing() {
    let owned = database("stored-counts-unknown");
    let db = owned.handle();
    db.session()
        .run("CREATE (:A)-[:R]->(:B)", params! {})
        .unwrap();
    for src in [
        "MATCH (n:Missing) RETURN count(n)",
        "MATCH ()-[r:MISSING]->() RETURN count(*)",
    ] {
        let rows = db.session().run(src, params! {}).unwrap().rows;
        assert_eq!(integers(rows), [[0]], "{src}");
        let explained = plan(db, &format!("EXPLAIN {src}"));
        assert!(!explained.iter().any(says_totals), "{src}");
    }
    owned.close().unwrap();
}

#[test]
fn the_plan_says_which_counts_come_from_totals() {
    let owned = database("stored-counts-plan");
    let db = owned.handle();
    db.session()
        .run("CREATE (:A {k: 1})-[:R {w: 1}]->(:B)", params! {})
        .unwrap();
    db.session()
        .run("CREATE (:A)-[:S]->(:B)", params! {})
        .unwrap();
    for (src, _) in PAIRS {
        let explained = plan(db, &format!("EXPLAIN {src}"));
        assert!(explained.iter().any(says_totals), "{src}");
    }
    for src in WALKED {
        let explained = plan(db, &format!("EXPLAIN {src}"));
        assert!(!explained.iter().any(says_totals), "{src}");
    }

    // All four totals, and one that a later part builds on: each profiled operator in pre-order
    // with its rows and work, so a walk or a shifted group shows.
    let count = ("Aggregate", 1, 1);
    let skipped = |name| (name, 0, 0);
    for (src, expected) in [
        (
            "MATCH (n) RETURN count(*)",
            vec![count, skipped("AllNodesScan")],
        ),
        (
            "MATCH (n:A) RETURN count(n)",
            vec![count, skipped("LabelScan")],
        ),
        (
            "MATCH ()-[r]->() RETURN count(r)",
            vec![count, skipped("Expand"), skipped("AllNodesScan")],
        ),
        (
            "MATCH ()-[r:R]->() RETURN count(r)",
            vec![count, skipped("Expand"), skipped("AllNodesScan")],
        ),
        (
            "MATCH (n:A) WITH count(*) AS c UNWIND [1, 2, 3] AS x RETURN c, x",
            vec![
                count,
                skipped("LabelScan"),
                ("Projection", 3, 0),
                ("ApplyUnwind", 3, 0),
                ("Unit", 1, 0),
            ],
        ),
    ] {
        let profiled = plan(db, &format!("PROFILE {src}"));
        assert!(profiled.iter().any(says_totals), "{src}");
        let found = operators(&profiled);
        let found: Vec<_> = found.iter().map(|(n, r, w)| (n.as_str(), *r, *w)).collect();
        assert_eq!(found, expected, "{src}");
    }
    owned.close().unwrap();
}

#[test]
fn totals_agree_after_a_failed_statement_and_its_rollback() {
    let owned = database("stored-counts-failed");
    let db = owned.handle();
    db.session()
        .run("CREATE (:A)-[:R]->(:B)", params! {})
        .unwrap();
    let mut tx = db.begin_write().unwrap();
    tx.run("CREATE (:A {k: 1})", params! {}).unwrap();
    // The second row fails after the first has written its node.
    tx.run("UNWIND [1, 0] AS x CREATE (:A {k: 1 / x})", params! {})
        .unwrap_err();
    tx.rollback();
    let read = |src: &str| db.session().run(src, params! {}).unwrap().rows;
    check(read, "the rollback");
    assert_eq!(integers(read(PAIRS[1].0)), [[1, 1]]);
    owned.close().unwrap();
}
