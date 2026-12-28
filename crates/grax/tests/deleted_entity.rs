//! What a statement answers when it reads a node or relationship it has deleted: the entity is not
//! found, and nothing the statement wrote is kept. `id()` and `count()` need no read and still
//! answer.

use grax::{params, Database, ResultCell, Value};
use grax_core::ErrorCode;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const SEED: &str = "CREATE (:P {x: 1})-[:K {w: 1}]->(:O {x: 2})";

/// Runs `test` over a fresh database holding [`SEED`].
fn with_seed(test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("deleted-entity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    run(owned.handle(), SEED).expect("seed");
    test(owned.handle());
    owned.close().unwrap();
}

fn run(db: &Database, statement: &str) -> Result<Vec<Vec<ResultCell>>, ErrorCode> {
    match db.session().run(statement, params! {}) {
        Ok(result) => Ok(result.rows),
        Err(error) => Err(error.code()),
    }
}

/// The seeded graph as a later statement reads it.
fn graph(db: &Database) -> String {
    let nodes = run(db, "MATCH (n) RETURN n").expect("nodes");
    let edges = run(db, "MATCH ()-[r]->() RETURN r").expect("relationships");
    format!("{nodes:?} {edges:?}")
}

/// Each statement fails with `code` and leaves the graph as it was.
fn assert_fails(code: ErrorCode, statements: &[&str]) {
    with_seed(|db| {
        let before = graph(db);
        for statement in statements {
            let answered = run(db, statement);
            assert!(
                matches!(&answered, Err(found) if *found == code),
                "{statement}: {answered:?}"
            );
            assert_eq!(graph(db), before, "{statement}");
        }
    });
}

#[test]
fn reading_a_deleted_node_answers_node_not_found() {
    assert_fails(
        ErrorCode::NodeNotFound,
        &[
            "MATCH (n:P) DETACH DELETE n RETURN n",
            "MATCH (n:P) DETACH DELETE n RETURN n.x",
            "MATCH (n:P) DETACH DELETE n RETURN n:P",
            "MATCH (n:P) DETACH DELETE n RETURN labels(n)",
            "MATCH (n:P) DETACH DELETE n RETURN keys(n)",
            "MATCH (n:P) DETACH DELETE n RETURN properties(n)",
            "MATCH (n:P) DETACH DELETE n RETURN n.x AS x ORDER BY x",
            "MATCH (n:P) DETACH DELETE n WITH n.x AS x RETURN x",
            "MATCH (n:P) DETACH DELETE n WITH n WHERE n.x = 1 RETURN 1",
            "MATCH (n:P) DETACH DELETE n CREATE ({x: n.x})",
            "MATCH (n:P)-[]->(o) DETACH DELETE n SET o.x = n.x",
            "MATCH (n:P) DETACH DELETE n SET n = {x: 3}",
            "MATCH (n:P) DETACH DELETE n SET n.x = 3",
            "MATCH (n:P) DETACH DELETE n WITH n MATCH (n:P) RETURN 1",
            "MATCH (n:P) DETACH DELETE n WITH n MATCH (n {x: 1}) RETURN 1",
            "MATCH (a:P)-[r]->() DELETE r, a RETURN a.x",
            "MATCH (a)-[r]->(b:O) DELETE r DELETE b RETURN b.x",
            "CREATE (n:Z {x: 1}) DELETE n RETURN n.x",
            "MATCH (n:P) DETACH DELETE n CREATE (z) DELETE z RETURN n.x",
            // The last clause reads what an earlier one deleted.
            "MATCH (n:P) DETACH DELETE n DELETE n.x",
        ],
    );
}

#[test]
fn reading_a_deleted_relationship_answers_edge_not_found() {
    assert_fails(
        ErrorCode::EdgeNotFound,
        &[
            "MATCH ()-[r:K]->() DELETE r RETURN r",
            "MATCH ()-[r:K]->() DELETE r RETURN r.w",
            "MATCH ()-[r:K]->() DELETE r RETURN r.never",
            "CREATE (a)-[r:K]->(b) DETACH DELETE a RETURN r",
            "MATCH ()-[r:K]->() DELETE r RETURN r:K",
            "MATCH ()-[r:K]->() DELETE r RETURN type(r)",
            "MATCH ()-[r:K]->() DELETE r RETURN keys(r)",
            "MATCH ()-[r:K]->() DELETE r RETURN properties(r)",
            "MATCH ()-[r:K]->() DELETE r WITH r.w AS w RETURN w",
            "MATCH ()-[r:K]->() DELETE r WITH r WHERE r.w = 1 RETURN 1",
            "MATCH ()-[r:K]->() DELETE r SET r = {w: 3}",
            // Removed with their node, by a statement that does not name them.
            "MATCH (n:P)-[r]->() DETACH DELETE n RETURN r",
            "MATCH (n:P)-[r]->() DETACH DELETE n RETURN r.w",
            "MATCH ()-[r]->(o:O) DETACH DELETE o RETURN type(r)",
            "MATCH (n:P)-[r]->() WITH n, collect(r) AS rs DETACH DELETE n RETURN rs",
            "MATCH (n:P)-[rs*1..1]->() DETACH DELETE n RETURN rs",
            "MATCH (n:P)-[r]->() DETACH DELETE n WITH r AS s RETURN s.w",
        ],
    );
}

#[test]
fn a_relationship_from_or_to_a_deleted_node_has_no_endpoint() {
    assert_fails(
        ErrorCode::MissingEndpoint,
        &[
            "MATCH (n:P) DETACH DELETE n CREATE (n)-[:R]->()",
            "MATCH (n:P) DETACH DELETE n CREATE ()-[:R]->(n)",
        ],
    );
}

#[test]
fn what_needs_no_read_still_answers_after_a_delete() {
    for (statement, expected) in [
        ("MATCH (n:P) DETACH DELETE n RETURN count(n)", 1),
        ("MATCH (n:P) DETACH DELETE n RETURN id(n) - id(n)", 0),
        ("MATCH ()-[r]->() DELETE r RETURN id(r) - id(r)", 0),
        ("MATCH (n:P) DETACH DELETE n DETACH DELETE n RETURN 1", 1),
        ("MATCH (n:P)-[r]->(o) DETACH DELETE n RETURN o.x", 2),
    ] {
        with_seed(|db| {
            let rows = run(db, statement);
            assert!(
                matches!(&rows, Ok(rows) if matches!(
                    rows[..],
                    [ref row] if matches!(row[..], [ResultCell::Value(Value::Int(v))] if v == expected)
                )),
                "{statement}: {rows:?}"
            );
        });
    }
}

#[test]
fn a_property_name_never_stored_reads_nothing_of_a_deleted_node() {
    with_seed(|db| {
        let rows = run(db, "MATCH (n:P) DETACH DELETE n RETURN n.never");
        assert!(
            matches!(&rows, Ok(rows) if matches!(
                rows[..],
                [ref row] if matches!(row[..], [ResultCell::Value(Value::Null)])
            )),
            "{rows:?}"
        );
    });
}
