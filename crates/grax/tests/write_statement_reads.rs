//! Statements that read and write in one explicit transaction never ask the write session to
//! write while one of their own cursors is still open: for every statement shape the results are
//! the expected values and the database's count of refused writes does not move.

use grax::{params, CollectedResultSet, Database, IndexState, ResultCell, Value, WriteTxn};
use grax_core::{CancellationToken, PublicPlanNode, StatementOutcome};
use grax_storage::{Catalog, IndexReadProduct, SegmentOutcome};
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

fn ints(result: &CollectedResultSet, column: usize) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match &row[column] {
            ResultCell::Value(Value::Int(number)) => *number,
            other => panic!("expected an integer, got {other:?}"),
        })
        .collect()
}

fn read(tx: &mut WriteTxn<'_>, statement: &str) -> CollectedResultSet {
    tx.run(statement, params! {}).unwrap()
}

fn people(tx: &mut WriteTxn<'_>) -> Vec<String> {
    strings(
        &read(tx, "MATCH (p:Person) RETURN p.name AS name ORDER BY name"),
        0,
    )
}

/// Three people and one `KNOWS` edge from Ada to Grace, with an online index on `Person.name`.
fn seeded(name: &'static str) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let session = db.session();
    for statement in [
        "CREATE (:Person {name: 'Ada', age: 36})",
        "CREATE (:Person {name: 'Grace', age: 45})",
        "CREATE (:Person {name: 'Alan', age: 41})",
        "MATCH (a:Person {name: 'Ada'}), (b:Person {name: 'Grace'}) CREATE (a)-[:KNOWS]->(b)",
    ] {
        session.run(statement, params! {}).unwrap();
    }
    // Registering an index wakes the scheduler, which would then run the job before the hand does.
    db.begin_shutdown();
    db.join().unwrap();
    let registration = db.storage().create_index_named("Person", "name").unwrap();
    let outcome = db
        .storage()
        .run_index_job_segment(registration.job_id, 100)
        .unwrap();
    assert_eq!(outcome, SegmentOutcome::Completed);
    (authority, owned)
}

/// Runs `shape` in one explicit transaction, requires the refused-write count not to move
/// across it, and rolls the transaction back so the next shape starts from the same rows.
fn shape(db: &Database, what: &str, run: impl FnOnce(&mut WriteTxn<'_>)) {
    let baseline = db.storage().refused_writes_for_test();
    let mut tx = db.begin_write().unwrap();
    run(&mut tx);
    tx.rollback();
    assert_eq!(db.storage().refused_writes_for_test(), baseline, "{what}");
}

/// Every node of the plan the statement returns, depth first, as its name and its `(rows, work)`.
fn plan_of(tx: &mut WriteTxn<'_>, statement: &str) -> Vec<(String, Option<(u64, u64)>)> {
    fn flatten(node: &PublicPlanNode, into: &mut Vec<(String, Option<(u64, u64)>)>) {
        let profile = node.profile.as_ref().map(|p| (p.rows, p.work));
        into.push((node.name.clone(), profile));
        node.children.iter().for_each(|child| flatten(child, into));
    }
    let outcome = tx
        .run_statement_controlled(statement, params! {}, &CancellationToken::new(), None)
        .unwrap();
    let StatementOutcome::Plan { plan } = outcome else {
        panic!("expected a plan for {statement}");
    };
    let mut nodes = Vec::new();
    plan.segments
        .iter()
        .for_each(|node| flatten(node, &mut nodes));
    nodes
}

/// The `name` and `value` of every argument of the first plan node called `node`.
fn node_args(tx: &mut WriteTxn<'_>, statement: &str, node: &str) -> Vec<(String, String)> {
    fn find<'a>(nodes: &'a [PublicPlanNode], name: &str) -> Option<&'a PublicPlanNode> {
        nodes.iter().find_map(|n| {
            if n.name == name {
                Some(n)
            } else {
                find(&n.children, name)
            }
        })
    }
    let outcome = tx
        .run_statement_controlled(statement, params! {}, &CancellationToken::new(), None)
        .unwrap();
    let StatementOutcome::Plan { plan } = outcome else {
        panic!("expected a plan for {statement}");
    };
    let found = find(&plan.segments, node).expect("the plan has the node");
    found
        .args
        .iter()
        .map(|a| (a.name.clone(), a.value.clone()))
        .collect()
}

/// The `(rows, work)` of the named plan node when the statement ran.
fn node_profile(tx: &mut WriteTxn<'_>, statement: &str, node: &str) -> (u64, u64) {
    plan_of(tx, &format!("PROFILE {statement}"))
        .into_iter()
        .find(|(name, _)| name == node)
        .and_then(|(_, profile)| profile)
        .expect("a profiled node")
}

/// The work the named scan operator did when the statement ran. A seek that fell back to a label
/// scan keeps its plan name but does the label scan's work, so the plan alone cannot show that
/// the index was used.
fn scan_work(tx: &mut WriteTxn<'_>, statement: &str, scan: &str) -> u64 {
    let nodes = plan_of(tx, &format!("PROFILE {statement}"));
    let (_, profile) = nodes
        .iter()
        .find(|(name, _)| name == scan)
        .expect("the plan has the scan");
    profile.expect("a profiled node").1
}

#[test]
fn write_statements_never_hit_the_live_read_refusal() {
    let (_authority, owned) = seeded("write-statement-reads");
    let db = owned.handle();

    shape(db, "match then create", |tx| {
        read(
            tx,
            "MATCH (a:Person {name: 'Ada'}) CREATE (:Person {name: 'Zed', age: 1})",
        );
        assert_eq!(people(tx), ["Ada", "Alan", "Grace", "Zed"]);
        let all = read(tx, "MATCH (n) RETURN count(n) AS total");
        assert_eq!(ints(&all, 0), [4]);
    });
    shape(db, "create an edge between matched nodes", |tx| {
        read(
            tx,
            "MATCH (a:Person {name: 'Alan'}), (b:Person {name: 'Grace'}) CREATE (a)-[:KNOWS]->(b)",
        );
        let knowers = read(
            tx,
            "MATCH (a:Person)-[:KNOWS]->(b:Person {name: 'Grace'}) RETURN a.name AS a ORDER BY a",
        );
        assert_eq!(strings(&knowers, 0), ["Ada", "Alan"]);
    });
    shape(db, "set an indexed property", |tx| {
        read(tx, "MATCH (p:Person {name: 'Ada'}) SET p.name = 'Adah'");
        let new = read(
            tx,
            "MATCH (p:Person) WHERE p.name = 'Adah' RETURN p.age AS age",
        );
        assert_eq!(ints(&new, 0), [36]);
        let old = read(
            tx,
            "MATCH (p:Person) WHERE p.name = 'Ada' RETURN p.age AS age",
        );
        assert!(old.rows.is_empty());
    });
    shape(db, "set an unindexed property", |tx| {
        read(tx, "MATCH (p:Person {name: 'Ada'}) SET p.age = 37");
        let age = read(tx, "MATCH (p:Person {name: 'Ada'}) RETURN p.age AS age");
        assert_eq!(ints(&age, 0), [37]);
    });
    shape(db, "set properties from a map", |tx| {
        read(
            tx,
            "MATCH (p:Person {name: 'Ada'}) SET p += {age: 50, city: 'Paris'}",
        );
        let row = read(
            tx,
            "MATCH (p:Person {name: 'Ada'}) RETURN p.age AS age, p.city AS city",
        );
        assert_eq!(
            (ints(&row, 0), strings(&row, 1)),
            (vec![50], vec!["Paris".to_owned()])
        );
    });
    shape(db, "set and remove a label", |tx| {
        read(tx, "MATCH (p:Person {name: 'Ada'}) SET p:Admin");
        let admins = read(tx, "MATCH (p:Admin) RETURN p.name AS name");
        assert_eq!(strings(&admins, 0), ["Ada"]);
        read(tx, "MATCH (p:Admin) REMOVE p:Admin");
        assert!(read(tx, "MATCH (p:Admin) RETURN p.name AS name")
            .rows
            .is_empty());
    });
    shape(db, "remove a property", |tx| {
        read(tx, "MATCH (p:Person {name: 'Alan'}) REMOVE p.age");
        let age = read(tx, "MATCH (p:Person {name: 'Alan'}) RETURN p.age AS age");
        assert!(matches!(age.rows[0][0], ResultCell::Value(Value::Null)));
    });
    shape(db, "delete an edge", |tx| {
        read(tx, "MATCH (:Person)-[r:KNOWS]->(:Person) DELETE r");
        let edges = read(tx, "MATCH (:Person)-[r:KNOWS]->(:Person) RETURN r");
        assert!(edges.rows.is_empty());
        assert_eq!(people(tx), ["Ada", "Alan", "Grace"]);
    });
    shape(db, "detach delete a node", |tx| {
        read(tx, "MATCH (p:Person {name: 'Ada'}) DETACH DELETE p");
        assert_eq!(people(tx), ["Alan", "Grace"]);
        let edges = read(tx, "MATCH (:Person)-[r:KNOWS]->(:Person) RETURN r");
        assert!(edges.rows.is_empty());
    });

    // Indexed statements: the plan must seek the index, and the index must be online for the
    // executor not to fall back to a label scan, which would hide the seek path.
    let index_key = {
        let view = db.storage().snapshot_read().unwrap();
        let catalog = db.storage().catalog().unwrap();
        let label = catalog.label_id("Person").unwrap().unwrap();
        let key = catalog.propkey_id("name").unwrap().unwrap();
        let (index, generation) = view
            .index_definition(label.get(), key.get())
            .unwrap()
            .unwrap();
        let row = view
            .index_catalog(index.get(), generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IndexState::Online);
        format!(
            "IndexKey {{ label: LabelId({}), prop: PropKeyId({}) }}",
            label.get(),
            key.get()
        )
    };
    shape(db, "indexed statements over pending rows", |tx| {
        let seek = "MATCH (p:Person) WHERE p.name = 'Zed' RETURN p.age AS age";
        assert!(plan_of(tx, &format!("EXPLAIN {seek}"))
            .iter()
            .any(|(name, _)| name == "IndexSeekScan"));
        let by_name = "MATCH (p:Person) WHERE p.name = 'Grace' RETURN p.age AS age";
        let by_age = "MATCH (p:Person) WHERE p.age = 45 RETURN p.age AS age";
        let label_scan = scan_work(tx, by_age, "LabelScan");
        assert!(
            scan_work(tx, by_name, "IndexSeekScan") < label_scan,
            "the seek used the index"
        );
        read(tx, "CREATE (:Person {name: 'Zed', age: 1})");
        assert_eq!(ints(&read(tx, seek), 0), [1]);
        assert!(scan_work(tx, seek, "IndexSeekScan") < scan_work(tx, by_age, "LabelScan"));
        read(tx, "MATCH (p:Person {name: 'Zed'}) SET p.name = 'Zeta'");
        assert!(read(tx, seek).rows.is_empty());
        let moved = read(
            tx,
            "MATCH (p:Person) WHERE p.name = 'Zeta' RETURN p.age AS age",
        );
        assert_eq!(ints(&moved, 0), [1]);
        let label_scan = scan_work(tx, by_age, "LabelScan");
        for (name, age) in [("Zeta", 2), ("Grace", 46)] {
            let set = format!("MATCH (p:Person) WHERE p.name = '{name}' SET p.age = {age}");
            let args = node_args(tx, &format!("EXPLAIN {set}"), "IndexSeekScan");
            let arg = |field: &str| {
                args.iter()
                    .find(|(n, _)| n == field)
                    .map(|(_, v)| v.as_str())
                    .unwrap()
            };
            assert_eq!(arg("key"), index_key);
            assert_eq!(
                arg("predicate"),
                format!("Conjuncts([Eq(Literal(Str(\"{name}\")))])")
            );
            let (rows, work) = node_profile(tx, &set, "IndexSeekScan");
            assert_eq!(rows, 1, "the seek matched only {name}");
            assert!(
                work < label_scan,
                "the {name} mutation's seek used the index"
            );
            let read_back = format!("MATCH (p:Person) WHERE p.name = '{name}' RETURN p.age AS age");
            assert_eq!(ints(&read(tx, &read_back), 0), [age]);
        }
    });
    shape(db, "mutation driven by an all-nodes scan", |tx| {
        read(tx, "CREATE (:Person {name: 'Zed', age: 1})");
        read(tx, "MATCH (n) SET n.seen = 1");
        let seen = read(
            tx,
            "MATCH (n) WHERE n.seen = 1 RETURN n.name AS name ORDER BY name",
        );
        assert_eq!(strings(&seen, 0), ["Ada", "Alan", "Grace", "Zed"]);
    });

    // A multi-statement transaction that commits, read back from a fresh session.
    let baseline = db.storage().refused_writes_for_test();
    let mut tx = db.begin_write().unwrap();
    read(&mut tx, "CREATE (:Person {name: 'Zoe', age: 20})");
    read(&mut tx, "MATCH (p:Person {name: 'Zoe'}) SET p.age = 21");
    let zoe = read(
        &mut tx,
        "MATCH (p:Person {name: 'Zoe'}) RETURN p.age AS age",
    );
    assert_eq!(ints(&zoe, 0), [21]);
    assert_eq!(people(&mut tx), ["Ada", "Alan", "Grace", "Zoe"]);
    read(&mut tx, "MATCH (p:Person {name: 'Alan'}) DETACH DELETE p");
    assert_eq!(people(&mut tx), ["Ada", "Grace", "Zoe"]);
    tx.commit().unwrap();
    assert_eq!(
        db.storage().refused_writes_for_test(),
        baseline,
        "mixed transaction"
    );
    let committed = db
        .session()
        .run(
            "MATCH (p:Person) RETURN p.name AS name ORDER BY name",
            params! {},
        )
        .unwrap();
    assert_eq!(strings(&committed, 0), ["Ada", "Grace", "Zoe"]);
    owned.close().unwrap();
}
