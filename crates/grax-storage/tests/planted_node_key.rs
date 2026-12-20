//! The planting seam seen from the public surface only: a malformed node key in a closed store ends
//! an all-node scan at its typed decode error after every valid row, and the seam never creates a
//! store. A malformed persisted index definition is a typed decode failure on every path that reads
//! it, and a refused mutation leaves the store as it was.

use grax_core::{ErrorCode, LabelId, PropKeyId, PropMap, Value};
use grax_storage::{Database, IndexReadProduct, StorageError, TraversalScanProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn a_planted_malformed_node_key_ends_an_all_node_scan_at_the_typed_decode_error() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("planted-node-key").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for _ in 0..3 {
            db.create_node(vec![], PropMap::new())?;
        }
        drop(db);
        Database::plant_malformed_node_key_for_test(path)?;
        Database::open(path)
    })
    .unwrap();
    let db = owned.handle();
    let baseline = db.open_read_txn_count();

    let parent = db.snapshot_read().unwrap();
    let mut cursor = parent.all_nodes_cursor(None).unwrap();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(cursor.next().expect("a valid row").expect("a decoded id"));
    }
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
    let failure = cursor.next();
    assert!(
        matches!(failure, Some(Err(StorageError::Codec(_)))),
        "{failure:?}"
    );
    if let Some(Err(error)) = &failure {
        assert_eq!(error.code(), ErrorCode::CodecError);
    }
    assert!(cursor.next().is_none());

    // The cursor's terminal event gave up its own share; the parent still holds the registration.
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    // Releasing the parent while the finished cursor is still held must reach baseline: the cursor
    // keeps nothing beyond its terminal event.
    drop(parent);
    assert_eq!(db.open_read_txn_count(), baseline);
    drop(cursor);
    assert_eq!(db.open_read_txn_count(), baseline);
    owned.close().unwrap();
}

#[test]
fn planting_into_a_missing_store_is_refused_and_creates_nothing() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("planted-missing").unwrap(),
    );
    let path = authority.path().unwrap();
    assert!(!path.exists());
    assert!(Database::plant_malformed_node_key_for_test(&path).is_err());
    assert!(!path.exists(), "the seam must not create a store");
}

const LABEL: LabelId = LabelId(7);
const PROP: PropKeyId = PropKeyId(3);

/// A store whose definition for `(LABEL, PROP)` holds a value of the wrong width, reopened.
fn store_with_malformed_definition(name: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        db.create_node(vec![], PropMap::new())?;
        drop(db);
        Database::plant_malformed_index_definition_for_test(path, LABEL, PROP)?;
        Database::open(path)
    })
    .unwrap()
}

fn assert_codec<T: std::fmt::Debug>(result: Result<T, StorageError>) {
    match result {
        Err(error @ StorageError::Codec(_)) => assert_eq!(error.code(), ErrorCode::CodecError),
        other => panic!("expected a codec error, got {other:?}"),
    }
}

#[test]
fn a_malformed_index_definition_fails_a_node_write_as_a_codec_error_and_changes_nothing() {
    let owned = store_with_malformed_definition("planted-definition-write");
    let db = owned.handle();
    let (rows, sequence) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());

    let props = PropMap::from([(PROP, Value::Int(1))]);
    assert_codec(db.create_node(vec![LABEL], props));

    assert_eq!(db.commit_seq().unwrap(), sequence);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    owned.close().unwrap();
}

#[test]
fn a_malformed_index_definition_fails_index_creation_as_a_codec_error_and_changes_nothing() {
    let owned = store_with_malformed_definition("planted-definition-ddl");
    let db = owned.handle();
    let (rows, sequence) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());

    assert_codec(db.create_index(LABEL, PROP));

    assert_eq!(db.commit_seq().unwrap(), sequence);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    owned.close().unwrap();
}

#[test]
fn a_malformed_index_definition_fails_the_snapshot_point_lookup_as_a_codec_error() {
    let owned = store_with_malformed_definition("planted-definition-read");
    let snapshot = owned.handle().snapshot_read().unwrap();
    assert_codec(snapshot.index_definition(LABEL.get(), PROP.get()));
    assert_eq!(
        snapshot
            .index_definition(LABEL.get(), PROP.get() + 1)
            .unwrap(),
        None,
        "a different property is unaffected"
    );
    drop(snapshot);
    owned.close().unwrap();
}
