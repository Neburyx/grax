//! External integration coverage for Phase 6 Slice 4c, Stories 3-4: the `grax_cli::RenderSource`
//! abstraction and the transaction-view half of AC3 -- proves that table, JSON, and NDJSON
//! rendering all resolve entity names (and, for table/path cells, hydrate records) through a live,
//! uncommitted `grax::WriteTxn` exactly as they already do through a committed
//! `grax_storage::Database`, using the same landed renderer functions with no parallel
//! `*_from_transaction` copies.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::time::Duration;

use grax::{Database, PathSnapshot, ResultCell};
use grax_cli::{
    render_edge_from_storage, render_json_from_storage, render_ndjson_from_storage,
    render_node_from_storage, render_path_from_storage, render_table_from_storage,
    MachineRenderError, RenderError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::WireError;

/// A fresh no-op observation tap for this file's tests, which prove transaction-view rendering
/// behavior, not the observation tap itself (Phase 6 Slice 7, sub-slice 7a, Story 4).
fn discard_tap() -> grax_cli::ObservationTap {
    grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
}

fn database(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// Phase 6 Slice 4c, Story 3 (AC3, table): `render_node_from_storage`/`render_edge_from_storage`
/// resolve a label/reltype/property-key first interned only inside a live `grax::WriteTxn`, and
/// would fail against the *committed* `Database` view for the identical entity -- proving this is a
/// genuine fix for a real gap, not a case that happened to pass either way.
#[test]
fn render_node_and_edge_from_storage_resolve_names_interned_only_inside_the_transaction() {
    let database = database("node-edge");

    let mut txn = database.handle().begin_write().unwrap();
    let result = txn
        .run(
            "CREATE (a:NewLabel {newProp: 1})-[e:NEWREL]->(b:NewLabel {newProp: 2}) RETURN a, e, b",
            HashMap::new(),
        )
        .unwrap();
    let ResultCell::Node(a) = &result.rows[0][0] else {
        panic!("expected a node in column 0, got {:?}", result.rows[0][0]);
    };
    let ResultCell::Edge(e) = &result.rows[0][1] else {
        panic!("expected an edge in column 1, got {:?}", result.rows[0][1]);
    };

    let rendered_node = render_node_from_storage(a, &txn).unwrap();
    assert_eq!(rendered_node, "(:NewLabel {newProp:1})");
    let rendered_edge = render_edge_from_storage(e, &txn).unwrap();
    assert_eq!(rendered_edge, "[:NEWREL]");

    // Contrast: the committed `Database` view (a fresh snapshot) cannot resolve a name interned
    // only inside the still-open transaction -- proving the transaction-backed path above is a
    // genuine fix, not incidentally correct.
    let against_committed = render_node_from_storage(a, database.handle().storage());
    assert!(
        matches!(
            against_committed,
            Err(RenderError::UnresolvedName(WireError::UnresolvedName { kind: "label", .. }))
        ),
        "expected the committed view to fail resolving an uncommitted label, got {against_committed:?}"
    );

    txn.rollback();
    drop(rendered_edge);
    drop(rendered_node);
    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 4c, Story 3 (AC3, table, path-specific): `render_path_from_storage` uniquely
/// re-hydrates node/edge *records* (not just names) -- this proves that hydration, not just name
/// resolution, succeeds through a live transaction for records created only inside it.
#[test]
fn render_path_from_storage_hydrates_records_created_only_inside_the_transaction() {
    let database = database("path");

    let mut txn = database.handle().begin_write().unwrap();
    let result = txn
        .run(
            "CREATE (a:NewLabel {newProp: 1})-[e:NEWREL]->(b:NewLabel {newProp: 2}) RETURN a, e, b",
            HashMap::new(),
        )
        .unwrap();
    let ResultCell::Node(a) = &result.rows[0][0] else {
        panic!("expected a node in column 0, got {:?}", result.rows[0][0]);
    };
    let ResultCell::Edge(e) = &result.rows[0][1] else {
        panic!("expected an edge in column 1, got {:?}", result.rows[0][1]);
    };
    let ResultCell::Node(b) = &result.rows[0][2] else {
        panic!("expected a node in column 2, got {:?}", result.rows[0][2]);
    };

    let snapshot_path = PathSnapshot {
        db: database.handle().storage().database_id(),
        nodes: vec![a.id, b.id],
        edges: vec![e.id],
    };

    let rendered = render_path_from_storage(&snapshot_path, &txn).unwrap();
    assert_eq!(
        rendered,
        "(:NewLabel {newProp:1})-[:NEWREL]->(:NewLabel {newProp:2})"
    );

    txn.rollback();
    drop(rendered);
    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 4c, Story 3 (AC3, table, full stack): `render_table_from_storage` end to end
/// against a live `grax::WriteTxn`, rendering a node, an edge, and -- critically, since a path cell
/// is the one case `render_table_from_storage`'s own dispatch chain reaches
/// `render_path_from_storage` rather than `render_node_from_storage`/`render_edge_from_storage`
/// directly -- a path, all backed by a schema never committed anywhere. This is exactly the shape
/// `run_in_active_transaction`'s table branch now drives in production; the dedicated node/edge and
/// path tests above already prove each renderer individually, but not through
/// `render_table_from_storage`'s own top-level dispatch.
#[test]
fn render_table_from_storage_end_to_end_through_an_active_transaction() {
    let database = database("table");

    let mut txn = database.handle().begin_write().unwrap();
    let result = txn
        .run(
            "CREATE (a:NewLabel {newProp: 1})-[e:NEWREL]->(b:NewLabel {newProp: 2}) RETURN a, e, b",
            HashMap::new(),
        )
        .unwrap();
    let ResultCell::Node(a) = &result.rows[0][0] else {
        panic!("expected a node in column 0, got {:?}", result.rows[0][0]);
    };
    let ResultCell::Edge(e) = &result.rows[0][1] else {
        panic!("expected an edge in column 1, got {:?}", result.rows[0][1]);
    };
    let ResultCell::Node(b) = &result.rows[0][2] else {
        panic!("expected a node in column 2, got {:?}", result.rows[0][2]);
    };
    let snapshot_path = PathSnapshot {
        db: database.handle().storage().database_id(),
        nodes: vec![a.id, b.id],
        edges: vec![e.id],
    };

    let augmented = grax::CollectedResultSet {
        columns: vec![
            "a".to_string(),
            "e".to_string(),
            "b".to_string(),
            "p".to_string(),
        ],
        rows: vec![vec![
            ResultCell::Node(a.clone()),
            ResultCell::Edge(e.clone()),
            ResultCell::Node(b.clone()),
            ResultCell::Path(snapshot_path),
        ]],
    };

    let rendered = render_table_from_storage(
        &augmented,
        Duration::from_micros(1_500),
        &txn,
        &discard_tap(),
    )
    .unwrap();
    // Column widths: "a"/"b" header=1, cell="(:NewLabel {newProp:N})"=23 -> width 23 each;
    // "e" header=1, cell="[:NEWREL]"=9 -> width 9;
    // "p" header=1, cell="(:NewLabel {newProp:1})-[:NEWREL]->(:NewLabel {newProp:2})"=58 -> width 58
    // ("p" is the last column, unpadded).
    assert_eq!(
        rendered,
        "a                       | e         | b                       | p\n\
         (:NewLabel {newProp:1}) | [:NEWREL] | (:NewLabel {newProp:2}) | (:NewLabel {newProp:1})-[:NEWREL]->(:NewLabel {newProp:2})\n\n\
         Rows: 1 | Elapsed: 1.5ms"
    );

    txn.rollback();
    drop(rendered);
    drop(augmented);
    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 4c, Story 4 (AC3, JSON/NDJSON): `render_json_from_storage`/`render_ndjson_from_storage`
/// resolve a label/property-key first interned only inside a live `grax::WriteTxn`, and would fail
/// against the *committed* `Database` view for the identical entity -- the same genuine-fix proof
/// Story 3 established for table rendering, completed here for both machine formats.
#[test]
fn render_json_and_ndjson_from_storage_resolve_names_interned_only_inside_the_transaction() {
    let database = database("json-ndjson");

    let mut txn = database.handle().begin_write().unwrap();
    let result = txn
        .run("CREATE (a:NewLabel {newProp: 1}) RETURN a", HashMap::new())
        .unwrap();

    let json = render_json_from_storage(&result, &txn, &discard_tap()).unwrap();
    assert!(
        json.contains("NewLabel") && json.contains("newProp"),
        "expected the JSON output to resolve the uncommitted label and property key, got: {json:?}"
    );

    let ndjson = render_ndjson_from_storage(&result, &txn, &discard_tap()).unwrap();
    assert!(
        ndjson.contains("NewLabel") && ndjson.contains("newProp"),
        "expected the NDJSON output to resolve the uncommitted label and property key, got: {ndjson:?}"
    );

    // Contrast: the committed `Database` view (a fresh snapshot) cannot resolve a name interned
    // only inside the still-open transaction -- proving the transaction-backed path above is a
    // genuine fix, not incidentally correct.
    let json_against_committed =
        render_json_from_storage(&result, database.handle().storage(), &discard_tap());
    assert!(
        matches!(
            json_against_committed,
            Err(MachineRenderError::Conversion(WireError::UnresolvedName {
                kind: "label",
                ..
            }))
        ),
        "expected the committed view to fail resolving an uncommitted label in JSON, got \
         {json_against_committed:?}"
    );
    let ndjson_against_committed =
        render_ndjson_from_storage(&result, database.handle().storage(), &discard_tap());
    assert!(
        matches!(
            ndjson_against_committed,
            Err(MachineRenderError::Conversion(WireError::UnresolvedName {
                kind: "label",
                ..
            }))
        ),
        "expected the committed view to fail resolving an uncommitted label in NDJSON, got \
         {ndjson_against_committed:?}"
    );

    txn.rollback();
    drop(ndjson);
    drop(json);
    drop(result);
    database.close().unwrap();
}
