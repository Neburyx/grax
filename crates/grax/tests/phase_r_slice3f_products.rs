//! Focused Phase R Slice 3f facade product evidence.
//!
//! This fixture deliberately exercises the public facade boundary: the product itself remains
//! internal, but the one-snapshot ownership, producer handoff, bounded consumer handle,
//! snapshot-only administration, and local-write behavior are observable at that boundary.

#![forbid(unsafe_code)]

use grax::{params, Database, PropMap, ReadTxn, ResultCell, ResultSet, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const READ_NAMES: &str = "MATCH (p:Person) RETURN p.name";

fn seed(db: &Database) {
    let write = db.storage().begin_write().expect("open fixture write");
    let person = write.intern_label("Person").expect("intern Person");
    let name = write.intern_propkey("name").expect("intern name");
    for value in ["Ada", "Grace"] {
        let mut props = PropMap::new();
        props.insert(name, Value::Str(value.to_owned()));
        write
            .create_node(vec![person], props)
            .expect("create fixture node");
    }
    write.commit().expect("commit fixture graph");
}

fn sorted_names(rows: &[Vec<ResultCell>]) -> Vec<String> {
    let mut names = rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(Value::Str(value)) => value.clone(),
            other => panic!("expected a String result cell, got {other:?}"),
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn drain_names(mut result: ResultSet) -> Vec<String> {
    let mut names = Vec::new();
    while let Some(batch) = result.next_batch().expect("stream remains truthful") {
        names.extend(batch.into_iter().map(|row| match &row[0] {
            ResultCell::Value(Value::Str(value)) => value.clone(),
            other => panic!("expected a String result cell, got {other:?}"),
        }));
    }
    result.close();
    names.sort();
    names
}

#[test]
fn explicit_snapshot_owner_is_reused_then_transferred_to_a_movable_result_handle() {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<ReadTxn>();
    assert_send_static::<ResultSet>();

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("owner-transfer").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create database");
    let db = owned.handle();
    // Keep the snapshot-registration observation deterministic: this test has no scheduler work.
    db.begin_shutdown();
    db.join().expect("stop fixture scheduler");
    seed(db);
    let baseline = db.storage().open_read_txn_count();

    let read = db.begin_read().expect("open explicit snapshot");
    assert_eq!(db.storage().open_read_txn_count(), baseline + 1);
    assert_eq!(
        sorted_names(
            &read
                .run(READ_NAMES, params! {})
                .expect("first held read")
                .rows
        ),
        ["Ada", "Grace"],
    );

    db.session()
        .run("CREATE (:Person {name: 'Zoe'})", params! {})
        .expect("commit concurrent writer");
    assert_eq!(
        sorted_names(
            &read
                .run(READ_NAMES, params! {})
                .expect("second held read")
                .rows
        ),
        ["Ada", "Grace"],
        "repeated reads use the original explicit snapshot rather than a fresh one"
    );
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline + 1,
        "held reads acquire no additional snapshot registration"
    );

    // Consuming ReadTxn transfers its sole owner into the producer; the returned handle can move,
    // but it carries only consumer state and snapshot-free batches.
    let result = read.stream(READ_NAMES, params! {}).expect("start stream");
    assert_eq!(db.storage().open_read_txn_count(), baseline + 1);
    let names = std::thread::spawn(move || drain_names(result))
        .join()
        .expect("moved result handle drains on its receiving thread");
    assert_eq!(names, ["Ada", "Grace"]);
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline,
        "result close releases the one producer-owned snapshot"
    );

    assert_eq!(
        sorted_names(
            &db.session()
                .run(READ_NAMES, params! {})
                .expect("fresh read")
                .rows
        ),
        ["Ada", "Grace", "Zoe"],
        "a new snapshot sees the later commit"
    );
    owned.close().unwrap();
}

#[test]
fn admin_projection_releases_its_snapshot_and_facade_uses_no_bridge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("admin-and-audit").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create database");
    let db = owned.handle();
    db.begin_shutdown();
    db.join().expect("stop fixture scheduler");
    seed(db);
    let baseline = db.storage().open_read_txn_count();

    let schema = db.schema().expect("project schema through one snapshot");
    assert_eq!(schema.value().labels, ["Person"]);
    assert_eq!(schema.value().property_keys, ["name"]);
    assert!(db
        .indexes()
        .expect("project empty index catalog")
        .value()
        .is_empty());
    assert!(db
        .index_job(9_999)
        .expect("project absent job")
        .value()
        .is_none());
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline,
        "the snapshot drops before the reservation-owning AdminRead escapes"
    );
    drop(schema);

    // The production facade and storage owner are bridge-free; retain a focused negative source
    // proof so the retired spellings cannot be reintroduced accidentally.
    let db_source = include_str!("../src/db.rs");
    for source in [
        db_source,
        include_str!("../src/producer.rs"),
        include_str!("../src/fluent.rs"),
        include_str!("../src/admin.rs"),
    ] {
        for forbidden in ["ReadView", "Backing", "read_view()", "into_view()"] {
            assert!(
                !source.contains(forbidden),
                "migrated facade ownership must not select the compatibility bridge: {forbidden}"
            );
        }
    }

    owned.close().unwrap();
}

#[test]
fn facade_write_uses_its_local_product_for_ryow_and_terminal_truth() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("local-write").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create database");
    let db = owned.handle();
    db.begin_shutdown();
    db.join().expect("stop fixture scheduler");
    seed(db);
    let baseline = db.storage().open_read_txn_count();

    let mut write = db.begin_write().expect("open explicit writer");
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline,
        "a local write product acquires no snapshot registration"
    );
    let created = write
        .run("CREATE (p:Person {name: 'Local'}) RETURN p", params! {})
        .expect("create through explicit local product");
    let ResultCell::Node(created_node) = &created.rows[0][0] else {
        panic!("CREATE RETURN p must yield the created node");
    };
    assert!(
        write
            .node(created_node.id)
            .expect("local node helper")
            .is_some(),
        "the direct facade helper reads the pending node through LocalRead"
    );
    assert_eq!(
        sorted_names(
            &write
                .run(READ_NAMES, params! {})
                .expect("read pending node through the same writer")
                .rows
        ),
        ["Ada", "Grace", "Local"],
        "a later statement observes the earlier pending create"
    );
    write
        .run(
            "MATCH (p:Person) WHERE p.name = 'Local' DELETE p",
            params! {},
        )
        .expect("delete the pending node");
    assert!(
        write
            .node(created_node.id)
            .expect("local node helper after delete")
            .is_none(),
        "the direct facade helper hides a pending delete"
    );
    write.commit().expect("commit local terminal");
    assert_eq!(
        sorted_names(
            &db.session()
                .run(READ_NAMES, params! {})
                .expect("fresh read")
                .rows
        ),
        ["Ada", "Grace"],
        "commit preserves the terminal truth of the pending delete"
    );
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline,
        "facade write planning/execution adds no snapshot registration"
    );

    db.session()
        .run("CREATE (:Person {name: 'Auto'})", params! {})
        .expect("auto-commit uses the owning product terminal");
    assert_eq!(
        sorted_names(
            &db.session()
                .run(READ_NAMES, params! {})
                .expect("fresh read")
                .rows
        ),
        ["Ada", "Auto", "Grace"],
        "the consumed auto-commit owner preserves its successful terminal result"
    );
    assert_eq!(db.storage().open_read_txn_count(), baseline);
    owned.close().unwrap();
}
