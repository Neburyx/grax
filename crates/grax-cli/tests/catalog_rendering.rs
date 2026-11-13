//! External integration coverage for the catalog-backed name population seam — proves the
//! reusable population primitives, the storage-backed one-shot helpers, and A4 (an unavailable
//! referenced name is a rendering failure, never a fabricated name or silent omission) against
//! real on-disk storage.

#![forbid(unsafe_code)]

use grax::{
    DatabaseId, EdgeId, EdgeSnapshot, LabelId, NodeId, NodeSnapshot, PropKeyId, PropMap, RelTypeId,
    Value,
};
use grax_cli::{
    populate_edge_names, populate_node_names, render_edge, render_edge_from_storage, render_node,
    render_node_from_storage, OwnedEntityNames, RenderError,
};
use grax_storage::{Catalog, Database, StorageError, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{EntityNameResolver, WireError};

struct SeededIds {
    person: LabelId,
    knows: RelTypeId,
    name: PropKeyId,
    since: PropKeyId,
}

fn seeded_database(tag: &str) -> (OwnedTemporaryDatabase<Database>, SeededIds) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let db = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let w = db.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let since = w.intern_propkey("since").unwrap();
    w.commit().unwrap();
    (
        db,
        SeededIds {
            person,
            knows,
            name,
            since,
        },
    )
}

fn node_snapshot(db_id: DatabaseId, labels: Vec<LabelId>, props: PropMap) -> NodeSnapshot {
    NodeSnapshot {
        db: db_id,
        id: NodeId(1),
        labels,
        props,
    }
}

fn edge_snapshot(db_id: DatabaseId, ty: RelTypeId, props: PropMap) -> EdgeSnapshot {
    EdgeSnapshot {
        db: db_id,
        id: EdgeId(1),
        ty,
        src: NodeId(1),
        dst: NodeId(2),
        props,
    }
}

#[test]
fn populates_one_shared_table_from_real_node_and_edge_catalog_names() {
    let (db, ids) = seeded_database("shared");

    let mut node_props = PropMap::new();
    node_props.insert(ids.name, Value::Str("Ada".to_string()));
    let node = node_snapshot(db.handle().database_id(), vec![ids.person], node_props);

    let mut edge_props = PropMap::new();
    edge_props.insert(ids.since, Value::Int(2020));
    let edge = edge_snapshot(db.handle().database_id(), ids.knows, edge_props);

    {
        let catalog = db.handle().catalog().unwrap();
        let catalog_ref: &dyn Catalog = &catalog;

        let mut names = OwnedEntityNames::new();
        populate_node_names(&node, catalog_ref, &mut names).unwrap();
        populate_edge_names(&edge, catalog_ref, &mut names).unwrap();

        let resolver: &dyn EntityNameResolver = &names;
        assert_eq!(
            render_node(&node, resolver).unwrap(),
            "(:Person {name:\"Ada\"})"
        );
        assert_eq!(
            render_edge(&edge, resolver).unwrap(),
            "[:KNOWS {since:2020}]"
        );
    }

    db.close().unwrap();
}

#[test]
fn renders_node_and_edge_end_to_end_from_real_storage() {
    let (db, ids) = seeded_database("e2e");

    let mut node_props = PropMap::new();
    node_props.insert(ids.name, Value::Str("Ada".to_string()));
    let node = node_snapshot(db.handle().database_id(), vec![ids.person], node_props);

    let mut edge_props = PropMap::new();
    edge_props.insert(ids.since, Value::Int(2020));
    let edge = edge_snapshot(db.handle().database_id(), ids.knows, edge_props);

    assert_eq!(
        render_node_from_storage(&node, db.handle()).unwrap(),
        "(:Person {name:\"Ada\"})"
    );
    assert_eq!(
        render_edge_from_storage(&edge, db.handle()).unwrap(),
        "[:KNOWS {since:2020}]"
    );

    db.close().unwrap();
}

#[test]
fn missing_label_fails_without_partial_node_text() {
    let (db, ids) = seeded_database("miss-label");
    let missing = LabelId(999_999);

    let mut props = PropMap::new();
    props.insert(ids.name, Value::Str("Ada".to_string()));
    let node = node_snapshot(db.handle().database_id(), vec![ids.person, missing], props);

    match render_node_from_storage(&node, db.handle()).unwrap_err() {
        RenderError::UnresolvedName(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "label");
            assert_eq!(id, missing.get());
        }
        other => panic!("expected an unresolved-label error, got {other:?}"),
    }

    db.close().unwrap();
}

#[test]
fn missing_relationship_type_fails_without_partial_edge_text() {
    let (db, ids) = seeded_database("miss-reltype");
    let missing = RelTypeId(999_999);

    let mut props = PropMap::new();
    props.insert(ids.since, Value::Int(2020));
    let edge = edge_snapshot(db.handle().database_id(), missing, props);

    match render_edge_from_storage(&edge, db.handle()).unwrap_err() {
        RenderError::UnresolvedName(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "relationship type");
            assert_eq!(id, missing.get());
        }
        other => panic!("expected an unresolved-relationship-type error, got {other:?}"),
    }

    db.close().unwrap();
}

#[test]
fn missing_property_key_fails_without_partial_entity_text() {
    let (db, ids) = seeded_database("miss-propkey");
    let missing = PropKeyId(999_999);

    let mut props = PropMap::new();
    props.insert(ids.name, Value::Str("Ada".to_string()));
    props.insert(missing, Value::Int(1));
    let node = node_snapshot(db.handle().database_id(), vec![ids.person], props);

    match render_node_from_storage(&node, db.handle()).unwrap_err() {
        RenderError::UnresolvedName(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "property key");
            assert_eq!(id, missing.get());
        }
        other => panic!("expected an unresolved-property-key error, got {other:?}"),
    }

    db.close().unwrap();
}

#[test]
fn catalog_acquisition_failure_remains_a_storage_error() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("busy").unwrap());
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..Default::default()
    };
    let db = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();

    // Exhaust the single admitted read slot before the helper tries to acquire its own.
    let held = db.handle().begin_read().unwrap();

    let node = node_snapshot(db.handle().database_id(), Vec::new(), PropMap::new());
    match render_node_from_storage(&node, db.handle()).unwrap_err() {
        RenderError::Storage(StorageError::Busy { .. }) => {}
        other => {
            panic!("expected RenderError::Storage(StorageError::Busy {{ .. }}), got {other:?}")
        }
    }

    drop(held);
    db.close().unwrap();
}

#[test]
fn catalog_lookup_failure_remains_a_storage_error() {
    struct FailingCatalog {
        fails_at: PropKeyId,
    }

    impl Catalog for FailingCatalog {
        fn label_id(&self, _name: &str) -> Result<Option<LabelId>, StorageError> {
            Ok(None)
        }
        fn label_name(&self, _id: LabelId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
        fn reltype_id(&self, _name: &str) -> Result<Option<RelTypeId>, StorageError> {
            Ok(None)
        }
        fn reltype_name(&self, _id: RelTypeId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
        fn propkey_id(&self, _name: &str) -> Result<Option<PropKeyId>, StorageError> {
            Ok(None)
        }
        fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
            if id == self.fails_at {
                Err(StorageError::Io("forced catalog read failure".to_string()))
            } else {
                Ok(Some("alpha".to_string()))
            }
        }
    }

    let lower = PropKeyId(1);
    let higher = PropKeyId(2);
    let catalog = FailingCatalog { fails_at: higher };

    let mut props = PropMap::new();
    props.insert(lower, Value::Int(1));
    props.insert(higher, Value::Int(2));
    let node = node_snapshot(DatabaseId(1), Vec::new(), props);

    let mut names = OwnedEntityNames::new();
    // A pre-existing, unrelated entry that must survive the failed population call untouched.
    names.insert_propkey(PropKeyId(999), "sentinel");

    match populate_node_names(&node, &catalog, &mut names).unwrap_err() {
        RenderError::Storage(StorageError::Io(message)) => {
            assert_eq!(message, "forced catalog read failure");
        }
        other => panic!("expected RenderError::Storage(StorageError::Io(_)), got {other:?}"),
    }

    let resolver: &dyn EntityNameResolver = &names;
    // The pre-existing sentinel survives...
    assert_eq!(resolver.propkey(PropKeyId(999)).unwrap(), "sentinel");
    // ...and the successfully-resolved-but-staged lower id was never inserted, proving that a
    // failed population call does not partially mutate the caller's table.
    assert_eq!(
        resolver.propkey(lower).unwrap_err(),
        WireError::UnresolvedName {
            kind: "property key",
            id: lower.get()
        }
    );
}
