//! Statements in one explicit write transaction read what earlier statements of that same
//! transaction created, through the ordinary query path, before anything is committed. The
//! stored row, the two pending nodes and the pending edge all take part in the same match.

use grax::{params, CollectedResultSet, Database, ResultCell, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn strings(result: &CollectedResultSet, column: usize) -> Vec<String> {
    result
        .rows
        .iter()
        .map(|row| match &row[column] {
            ResultCell::Value(Value::Str(text)) => text.clone(),
            other => panic!("expected a string, got {other:?}"),
        })
        .collect()
}

fn count(db: &Database) -> usize {
    db.session()
        .run("MATCH (p:Person) RETURN p", params! {})
        .unwrap()
        .rows
        .len()
}

#[test]
fn a_node_created_in_a_transaction_is_matched_by_the_same_transaction() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("own-writes-statements").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    db.session()
        .run("CREATE (:Person {name: 'Ada', age: 36})", params! {})
        .unwrap();

    let mut tx = db.begin_write().unwrap();
    tx.run("CREATE (:Person {name: 'Zoe', age: 20})", params! {})
        .unwrap();
    let zoe = tx
        .run(
            "MATCH (p:Person) WHERE p.name = 'Zoe' RETURN p.name AS name",
            params! {},
        )
        .unwrap();
    assert_eq!(strings(&zoe, 0), ["Zoe"]);

    tx.run("CREATE (:Person {name: 'Yan', age: 21})", params! {})
        .unwrap();
    tx.run(
        "MATCH (a:Person {name: 'Zoe'}), (b:Person {name: 'Yan'}) CREATE (a)-[:KNOWS]->(b)",
        params! {},
    )
    .unwrap();
    let everyone = tx
        .run(
            "MATCH (p:Person) RETURN p.name AS name ORDER BY name",
            params! {},
        )
        .unwrap();
    assert_eq!(strings(&everyone, 0), ["Ada", "Yan", "Zoe"]);
    let knows = tx
        .run(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS a, b.name AS b",
            params! {},
        )
        .unwrap();
    assert_eq!(
        (strings(&knows, 0), strings(&knows, 1)),
        (vec!["Zoe".to_owned()], vec!["Yan".to_owned()])
    );

    assert_eq!(count(db), 1, "nothing is visible outside before the commit");
    tx.commit().unwrap();
    assert_eq!(count(db), 3);
    owned.close().unwrap();
}
