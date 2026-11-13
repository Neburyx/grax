//! External integration coverage for `render_result_cell_from_storage` — proves A3 (entities
//! nested in result lists or maps render with the same compact forms as top-level entities) and
//! that the container grammar matches `Value::List`/`Value::Map` exactly, against real storage.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use grax::{LabelId, NodeId, PathSnapshot, ResultCell, Value};
use grax_cli::{
    render_edge_from_storage, render_node_from_storage, render_path_from_storage,
    render_result_cell_from_storage, render_value, RenderError,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::WireError;

#[path = "support/mod.rs"]
mod support;
use support::database as support_database;

fn temporary_database(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

struct Fixture {
    database: OwnedTemporaryDatabase<Database>,
    ada: NodeId,
    bob: NodeId,
    ada_knows_bob: grax::EdgeId,
}

fn seeded_fixture(tag: &str) -> Fixture {
    // Phase 6 Slice 8, sub-slice 8b, Story 2: the standard Ada--KNOWS(2020)-->Bob graph is the
    // same shared fixture consumed by `phase6_snap`'s canonical witnesses, via
    // `tests/support/database.rs`, rather than an independently drifting copy of this seeding
    // logic.
    let database = temporary_database(tag);
    let db = database.handle();

    let ids = support_database::seed_ada_knows_bob(db);

    Fixture {
        database,
        ada: ids.ada,
        bob: ids.bob,
        ada_knows_bob: ids.ada_knows_bob,
    }
}

#[test]
fn scalar_only_result_containers_match_value_container_grammar() {
    let database = temporary_database("scalar-grammar");
    let db = database.handle();

    // A key requiring `Value::Str` escaping, inserted out of lexical order; the map's "z" value is
    // itself a list (list-in-map), and the whole map is itself a list element (map-in-list) — both
    // container kinds recurse through each other.
    let mut inner_value_map = BTreeMap::new();
    inner_value_map.insert(
        "z".to_string(),
        Value::List(vec![Value::Null, Value::Int(2)]),
    );
    inner_value_map.insert("a\"b".to_string(), Value::Bool(true));
    let value_fixture = Value::List(vec![Value::Map(inner_value_map.clone())]);

    let mut inner_cell_map = BTreeMap::new();
    inner_cell_map.insert(
        "z".to_string(),
        ResultCell::List(vec![
            ResultCell::Value(Value::Null),
            ResultCell::Value(Value::Int(2)),
        ]),
    );
    inner_cell_map.insert("a\"b".to_string(), ResultCell::Value(Value::Bool(true)));
    let cell_fixture = ResultCell::List(vec![ResultCell::Map(inner_cell_map)]);

    let expected = render_value(&value_fixture);
    let actual = render_result_cell_from_storage(&cell_fixture, db).unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual, "[{\"a\\\"b\": true, \"z\": [null, 2]}]".to_string());

    drop(actual);
    drop(expected);
    drop(cell_fixture);
    drop(value_fixture);
    database.close().unwrap();
}

#[test]
fn empty_result_containers_render_with_locked_delimiters() {
    let database = temporary_database("empty");
    let db = database.handle();

    assert_eq!(
        render_result_cell_from_storage(&ResultCell::List(Vec::new()), db).unwrap(),
        "[]"
    );
    assert_eq!(
        render_result_cell_from_storage(&ResultCell::Map(BTreeMap::new()), db).unwrap(),
        "{}"
    );

    database.close().unwrap();
}

#[test]
fn renders_real_node_edge_and_path_occurrences_inside_a_list() {
    let fixture = seeded_fixture("list-entities");
    let db = fixture.database.handle();

    let node_snapshot = db.node(fixture.ada).unwrap().unwrap();
    let edge_snapshot = db.edge(fixture.ada_knows_bob).unwrap().unwrap();
    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![fixture.ada, fixture.bob],
        edges: vec![fixture.ada_knows_bob],
    };

    let cell = ResultCell::List(vec![
        ResultCell::Node(node_snapshot),
        ResultCell::Edge(edge_snapshot),
        ResultCell::Path(path),
    ]);

    let rendered = render_result_cell_from_storage(&cell, db).unwrap();
    assert_eq!(
        rendered,
        "[(:Person {name:\"Ada\"}), [:KNOWS {since:2020}], \
(:Person {name:\"Ada\"})-[:KNOWS {since:2020}]->(:Person {name:\"Bob\"})]"
    );

    drop(rendered);
    drop(cell);
    fixture.database.close().unwrap();
}

#[test]
fn renders_an_entity_as_a_string_keyed_map_value() {
    let fixture = seeded_fixture("map-entity");
    let db = fixture.database.handle();

    let node_snapshot = db.node(fixture.ada).unwrap().unwrap();
    let mut map = BTreeMap::new();
    map.insert("entity".to_string(), ResultCell::Node(node_snapshot));
    let cell = ResultCell::Map(map);

    let rendered = render_result_cell_from_storage(&cell, db).unwrap();
    assert_eq!(rendered, "{\"entity\": (:Person {name:\"Ada\"})}");

    drop(rendered);
    drop(cell);
    fixture.database.close().unwrap();
}

#[test]
fn renders_an_entity_through_multiple_container_levels() {
    let fixture = seeded_fixture("deep-nesting");
    let db = fixture.database.handle();

    let node_snapshot = db.node(fixture.ada).unwrap().unwrap();

    // Map -> List -> Map -> Node
    let mut innermost = BTreeMap::new();
    innermost.insert("node".to_string(), ResultCell::Node(node_snapshot));
    let list = ResultCell::List(vec![ResultCell::Map(innermost)]);
    let mut outer = BTreeMap::new();
    outer.insert("items".to_string(), list);
    let cell = ResultCell::Map(outer);

    let rendered = render_result_cell_from_storage(&cell, db).unwrap();
    assert_eq!(
        rendered,
        "{\"items\": [{\"node\": (:Person {name:\"Ada\"})}]}"
    );

    drop(rendered);
    drop(cell);
    fixture.database.close().unwrap();
}

#[test]
fn deeply_nested_unresolved_name_preserves_the_existing_error() {
    let fixture = seeded_fixture("deep-error");
    let db = fixture.database.handle();

    let good_snapshot = db.node(fixture.ada).unwrap().unwrap();
    // Construct a genuinely bad node beneath valid sibling material, so a partial prefix would
    // have existed internally if the buffer were ever exposed on failure.
    let mut bad_snapshot = good_snapshot.clone();
    bad_snapshot.labels.push(LabelId(999_999));

    // "1_good" sorts before "2_bad" in `BTreeMap` order, so the valid sibling renders first and a
    // partial buffer genuinely exists internally before the failing leaf is reached.
    let mut inner_map = BTreeMap::new();
    inner_map.insert("1_good".to_string(), ResultCell::Node(good_snapshot));
    inner_map.insert("2_bad".to_string(), ResultCell::Node(bad_snapshot));
    let list = ResultCell::List(vec![ResultCell::Map(inner_map)]);
    let mut outer = BTreeMap::new();
    outer.insert("wrapper".to_string(), list);
    let cell = ResultCell::Map(outer);

    match render_result_cell_from_storage(&cell, db).unwrap_err() {
        RenderError::UnresolvedName(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "label");
            assert_eq!(id, 999_999);
        }
        other => panic!("expected an unresolved-label error, got {other:?}"),
    }

    drop(cell);
    fixture.database.close().unwrap();
}

#[test]
fn top_level_result_variants_match_their_direct_renderers() {
    let fixture = seeded_fixture("top-level-parity");
    let db = fixture.database.handle();

    let node_snapshot = db.node(fixture.ada).unwrap().unwrap();
    let edge_snapshot = db.edge(fixture.ada_knows_bob).unwrap().unwrap();
    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![fixture.ada, fixture.bob],
        edges: vec![fixture.ada_knows_bob],
    };
    let value = Value::Int(42);

    let value_cell = ResultCell::Value(value.clone());
    assert_eq!(
        render_result_cell_from_storage(&value_cell, db).unwrap(),
        render_value(&value)
    );
    assert_eq!(
        render_result_cell_from_storage(&value_cell, db).unwrap(),
        "42"
    );

    let node_cell = ResultCell::Node(node_snapshot.clone());
    assert_eq!(
        render_result_cell_from_storage(&node_cell, db).unwrap(),
        render_node_from_storage(&node_snapshot, db).unwrap()
    );
    assert_eq!(
        render_result_cell_from_storage(&node_cell, db).unwrap(),
        "(:Person {name:\"Ada\"})"
    );

    let edge_cell = ResultCell::Edge(edge_snapshot.clone());
    assert_eq!(
        render_result_cell_from_storage(&edge_cell, db).unwrap(),
        render_edge_from_storage(&edge_snapshot, db).unwrap()
    );
    assert_eq!(
        render_result_cell_from_storage(&edge_cell, db).unwrap(),
        "[:KNOWS {since:2020}]"
    );

    let path_cell = ResultCell::Path(path.clone());
    assert_eq!(
        render_result_cell_from_storage(&path_cell, db).unwrap(),
        render_path_from_storage(&path, db).unwrap()
    );
    assert_eq!(
        render_result_cell_from_storage(&path_cell, db).unwrap(),
        "(:Person {name:\"Ada\"})-[:KNOWS {since:2020}]->(:Person {name:\"Bob\"})"
    );

    drop(path_cell);
    drop(edge_cell);
    drop(node_cell);
    drop(value_cell);
    drop(path);
    drop(edge_snapshot);
    drop(node_snapshot);
    fixture.database.close().unwrap();
}
