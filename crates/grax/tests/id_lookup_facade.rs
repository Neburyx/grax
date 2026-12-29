//! A statement that names its node by id answers the same through every way into the library.

use grax::{params, CancellationToken, Database, Value};
use grax_core::{PublicPlanNode, ResultCell, StatementOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BY_ID: &str = "MATCH (a)-->(b) WHERE id(a) = $id RETURN b.k /* a short arrow */";
const COMMENTED: &str = "MATCH (n) // by id\nWHERE id(n) /* the node */ = $id RETURN n.k";

fn ints(rows: &[Vec<ResultCell>]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row[..] {
            [ResultCell::Value(Value::Int(n))] => n,
            _ => panic!("unexpected row: {row:?}"),
        })
        .collect()
}

fn names(nodes: &[PublicPlanNode], out: &mut Vec<String>) {
    for node in nodes {
        out.push(node.name.clone());
        names(&node.children, out);
    }
}

fn assert_looks_up(outcome: StatementOutcome) {
    let StatementOutcome::Plan { plan } = outcome else {
        panic!("expected a plan: {outcome:?}");
    };
    let mut steps = Vec::new();
    names(&plan.segments, &mut steps);
    assert!(steps.iter().any(|s| s == "NodeByIdSeek"), "{steps:?}");
    assert!(!steps.iter().any(|s| s.ends_with("Scan")), "{steps:?}");
}

#[test]
fn every_way_in_runs_a_lookup_by_id() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("id-lookup-facade").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let session = db.session();
    session
        .run_statement_controlled(
            "CREATE (:P {k: 1})-[:R]->(:P {k: 2})",
            params! {},
            &CancellationToken::new(),
            None,
        )
        .unwrap();
    let first = session
        .run("MATCH (n:P {k: 1}) RETURN id(n)", params! {})
        .unwrap();
    let id = ints(&first.rows)[0];

    for (statement, wanted) in [(BY_ID, 2), (COMMENTED, 1)] {
        let given = || params! { "id" => id };
        assert_eq!(
            ints(&session.run(statement, given()).unwrap().rows),
            [wanted]
        );
        let read = db.begin_read().unwrap();
        assert_eq!(ints(&read.run(statement, given()).unwrap().rows), [wanted]);
        for mut stream in [
            session.stream(statement, given()).unwrap(),
            read.stream(statement, given()).unwrap(),
        ] {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                rows.extend(batch);
            }
            assert_eq!(ints(&rows), [wanted]);
        }
        let mut write = db.begin_write().unwrap();
        assert_eq!(ints(&write.run(statement, given()).unwrap().rows), [wanted]);
        for modifier in ["EXPLAIN", "PROFILE"] {
            let src = format!("{modifier} {statement}");
            session.run(&src, given()).expect_err("rows only");
            let cancel = CancellationToken::new();
            assert_looks_up(
                session
                    .run_statement_controlled(&src, given(), &cancel, None)
                    .unwrap(),
            );
            assert_looks_up(
                write
                    .run_statement_controlled(&src, given(), &cancel, None)
                    .unwrap(),
            );
        }
        write.rollback();
    }

    // A write transaction finds by id the node that it has just made.
    let mut write = db.begin_write().unwrap();
    let made = write
        .run("CREATE (n:P {k: 3}) RETURN id(n)", params! {})
        .unwrap();
    let made = ints(&made.rows)[0];
    let found = write
        .run(
            "MATCH (n) WHERE id(n) = $id RETURN n.k",
            params! { "id" => made },
        )
        .unwrap();
    assert_eq!(ints(&found.rows), [3]);
}
