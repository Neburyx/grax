//! External integration coverage for the storage-backed path renderer — proves A2 end to end
//! (hydration, direction, topology validation, and catalog-backed naming) against real storage.

#![forbid(unsafe_code)]

use grax::{NodeId, PathSnapshot, PropKeyId, PropMap, Value};
use grax_cli::{
    render_edge_from_storage, render_node_from_storage, render_path_from_storage, PathRenderError,
    RenderError,
};
use grax_storage::{Database, StorageError, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn temporary_database(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

fn temporary_database_with_limits(
    tag: &str,
    limits: WriteLimits,
) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap()
}

fn person_props(name: &str) -> PropMap {
    let mut props = PropMap::new();
    props.insert(PropKeyId(0), Value::Str(name.to_string()));
    props
}

#[test]
fn renders_top_level_entities_and_multi_segment_path_with_catalog_names() {
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..Default::default()
    };
    let database = temporary_database_with_limits("multi-segment", limits);
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let mentors = w.intern_reltype("MENTORS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let since = w.intern_propkey("since").unwrap();

    let mut ada_props = PropMap::new();
    ada_props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], ada_props).unwrap();

    let mut bob_props = PropMap::new();
    bob_props.insert(name, Value::Str("Bob".to_string()));
    let bob = w.create_node(vec![person], bob_props).unwrap();

    let mut cy_props = PropMap::new();
    cy_props.insert(name, Value::Str("Cy".to_string()));
    let cy = w.create_node(vec![person], cy_props).unwrap();

    let mut knows_props = PropMap::new();
    knows_props.insert(since, Value::Int(2020));
    let ada_knows_bob = w.create_edge(ada, bob, knows, knows_props).unwrap();

    // Stored Cy -> Bob; the path below traverses it Bob -> Cy (backward).
    let cy_mentors_bob = w.create_edge(cy, bob, mentors, PropMap::new()).unwrap();

    w.commit().unwrap();

    // Top-level entity rendering, hydrated the same way the future REPL row path will.
    let ada_snapshot = db.node(ada).unwrap().unwrap();
    let rendered_ada = render_node_from_storage(&ada_snapshot, db).unwrap();
    assert_eq!(rendered_ada, "(:Person {name:\"Ada\"})");
    assert_eq!(db.open_read_txn_count(), 0);

    let knows_snapshot = db.edge(ada_knows_bob).unwrap().unwrap();
    let rendered_knows = render_edge_from_storage(&knows_snapshot, db).unwrap();
    assert_eq!(rendered_knows, "[:KNOWS {since:2020}]");
    assert_eq!(db.open_read_txn_count(), 0);

    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![ada, bob, cy],
        edges: vec![ada_knows_bob, cy_mentors_bob],
    };

    let rendered = render_path_from_storage(&path, db).unwrap();
    assert_eq!(
        rendered,
        "(:Person {name:\"Ada\"})-[:KNOWS {since:2020}]->(:Person {name:\"Bob\"})<-[:MENTORS]-(:Person {name:\"Cy\"})"
    );
    assert_eq!(db.open_read_txn_count(), 0);

    drop(rendered);
    drop(path);
    drop(rendered_knows);
    drop(knows_snapshot);
    drop(rendered_ada);
    drop(ada_snapshot);
    database.close().unwrap();
}

#[test]
fn renders_a_self_loop_segment_forward() {
    let database = temporary_database("self-loop");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let ty = w.intern_reltype("KNOWS").unwrap();
    let node = w.create_node(Vec::new(), PropMap::new()).unwrap();
    let loop_edge = w.create_edge(node, node, ty, PropMap::new()).unwrap();
    w.commit().unwrap();

    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![node, node],
        edges: vec![loop_edge],
    };

    let rendered = render_path_from_storage(&path, db).unwrap();
    assert_eq!(rendered, "()-[:KNOWS]->()");

    drop(rendered);
    drop(path);
    database.close().unwrap();
}

#[test]
fn renders_a_single_node_path() {
    let database = temporary_database("single-node");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mut props = PropMap::new();
    props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();

    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![ada],
        edges: Vec::new(),
    };

    assert_eq!(
        render_path_from_storage(&path, db).unwrap(),
        "(:Person {name:\"Ada\"})"
    );

    drop(path);
    database.close().unwrap();
}

#[test]
fn rejects_empty_and_length_mismatched_paths() {
    let database = temporary_database("length-mismatch");
    let db = database.handle();
    let before = db.open_read_txn_count();

    let empty = PathSnapshot {
        db: db.database_id(),
        nodes: Vec::new(),
        edges: Vec::new(),
    };
    match render_path_from_storage(&empty, db).unwrap_err() {
        RenderError::InvalidPath(PathRenderError::LengthMismatch { nodes, edges }) => {
            assert_eq!(nodes, 0);
            assert_eq!(edges, 0);
        }
        other => panic!("expected LengthMismatch, got {other:?}"),
    }

    let mismatched = PathSnapshot {
        db: db.database_id(),
        nodes: vec![NodeId(1), NodeId(2)],
        edges: Vec::new(),
    };
    match render_path_from_storage(&mismatched, db).unwrap_err() {
        RenderError::InvalidPath(PathRenderError::LengthMismatch { nodes, edges }) => {
            assert_eq!(nodes, 2);
            assert_eq!(edges, 0);
        }
        other => panic!("expected LengthMismatch, got {other:?}"),
    }

    // Rejection happened before any storage access.
    assert_eq!(db.open_read_txn_count(), before);

    drop(mismatched);
    drop(empty);
    database.close().unwrap();
}

#[test]
fn rejects_an_edge_that_does_not_connect_its_positioned_nodes() {
    let database = temporary_database("inconsistent");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let ty = w.intern_reltype("KNOWS").unwrap();
    let a = w.create_node(Vec::new(), person_props("A")).unwrap();
    let b = w.create_node(Vec::new(), person_props("B")).unwrap();
    let c = w.create_node(Vec::new(), person_props("C")).unwrap();
    let a_to_c = w.create_edge(a, c, ty, PropMap::new()).unwrap();
    w.commit().unwrap();

    // The only edge is really A -> C, but the path positions it between A and B.
    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![a, b],
        edges: vec![a_to_c],
    };

    match render_path_from_storage(&path, db).unwrap_err() {
        RenderError::InvalidPath(PathRenderError::InconsistentSegment {
            index,
            edge,
            preceding,
            following,
            src,
            dst,
        }) => {
            assert_eq!(index, 0);
            assert_eq!(edge, a_to_c);
            assert_eq!(preceding, a);
            assert_eq!(following, b);
            assert_eq!(src, a);
            assert_eq!(dst, c);
        }
        other => panic!("expected InconsistentSegment, got {other:?}"),
    }

    drop(path);
    database.close().unwrap();
}

#[test]
fn deleted_path_node_is_a_missing_node_render_error() {
    let database = temporary_database("deleted-node");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let isolated = w.create_node(Vec::new(), PropMap::new()).unwrap();
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    w.delete_node(isolated).unwrap();
    w.commit().unwrap();

    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![isolated],
        edges: Vec::new(),
    };
    match render_path_from_storage(&path, db).unwrap_err() {
        RenderError::InvalidPath(PathRenderError::MissingNode(id)) => assert_eq!(id, isolated),
        other => panic!("expected MissingNode, got {other:?}"),
    }

    drop(path);
    database.close().unwrap();
}

#[test]
fn deleted_path_edge_is_a_missing_edge_render_error() {
    let database = temporary_database("deleted-edge");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let ty = w.intern_reltype("KNOWS").unwrap();
    let a = w.create_node(Vec::new(), PropMap::new()).unwrap();
    let b = w.create_node(Vec::new(), PropMap::new()).unwrap();
    let edge = w.create_edge(a, b, ty, PropMap::new()).unwrap();
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    w.delete_edge(edge).unwrap();
    w.commit().unwrap();

    // Both nodes still exist; only the edge record is gone.
    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![a, b],
        edges: vec![edge],
    };
    match render_path_from_storage(&path, db).unwrap_err() {
        RenderError::InvalidPath(PathRenderError::MissingEdge(id)) => assert_eq!(id, edge),
        other => panic!("expected MissingEdge, got {other:?}"),
    }

    drop(path);
    database.close().unwrap();
}

#[test]
fn hydration_read_failure_remains_a_storage_error() {
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..Default::default()
    };
    let database = temporary_database_with_limits("hydration-busy", limits);
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let node = w.create_node(Vec::new(), PropMap::new()).unwrap();
    w.commit().unwrap();

    // Exhaust the single admitted read slot before hydration tries to acquire its own.
    let held = db.begin_read().unwrap();

    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![node],
        edges: Vec::new(),
    };
    match render_path_from_storage(&path, db).unwrap_err() {
        RenderError::Storage(StorageError::Busy { .. }) => {}
        other => {
            panic!("expected RenderError::Storage(StorageError::Busy {{ .. }}), got {other:?}")
        }
    }

    drop(held);
    drop(path);
    database.close().unwrap();
}
