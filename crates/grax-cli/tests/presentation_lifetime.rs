//! Phase 6 Slice 5, sub-slice 5a, Story 5 (AC3): a `TablePresentation`/`DdlPresentation` materialized
//! while a backing embedded transaction or database view is live remains usable and renders exactly
//! after that view is gone -- no dangling-borrow failure or panic. Also covers the payload-free
//! `Committed` acknowledgement's renderers (Phase 6 Slice 5, sub-slice 5c, Story 2) -- included here
//! rather than a new file since, like `DdlPresentation`, it never touches storage at all, so the same
//! "survives a dropped database" framing is trivially (but usefully) true for it too.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time::Duration;

use grax::{Database, PathSnapshot, ResultCell};
use grax_cli::{
    materialize_table, render_committed_json, render_committed_ndjson, render_committed_table,
    render_ddl_json, render_ddl_ndjson, render_ddl_table, render_json, render_ndjson, render_table,
    DdlPresentation,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/mod.rs"]
mod support;

// Phase 6 Slice 8, sub-slice 8b, Story 3 (path updated by Story 7's facade consolidation):
// delegates to the shared `tests/support/database.rs` path helper the new `phase6_gate`/
// `phase6_snap` canonical witnesses also consume (identical
// behavior; only the tag string in the generated temp filename differs), so
// `ddl_presentation_survives_dropped_database_for_every_job_state` consumes the same facility.
fn database(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// Materialize a result containing a newly interned entity, nested content, and a hydrated path
/// while a transaction is live; commit the transaction; then render all three formats from the
/// already-materialized presentation and assert the exact expected strings -- proving no
/// dangling-borrow panic and correct output after the view is gone.
#[test]
fn table_and_machine_results_survive_committed_transaction() {
    let database = database("committed");
    let mut txn = database.handle().begin_write().unwrap();

    let created = txn
        .run(
            "CREATE (a:Person {name: \"Ada\"})-[e:KNOWS {since: 2020}]->(b:Person {name: \"Bob\"}) \
             RETURN a, e, b",
            HashMap::new(),
        )
        .unwrap();
    let ResultCell::Node(a) = &created.rows[0][0] else {
        panic!("expected a node in column 0, got {:?}", created.rows[0][0]);
    };
    let ResultCell::Edge(e) = &created.rows[0][1] else {
        panic!("expected an edge in column 1, got {:?}", created.rows[0][1]);
    };
    let ResultCell::Node(b) = &created.rows[0][2] else {
        panic!("expected a node in column 2, got {:?}", created.rows[0][2]);
    };

    let path_snapshot = PathSnapshot {
        db: database.handle().storage().database_id(),
        nodes: vec![a.id, b.id],
        edges: vec![e.id],
    };

    let mut nested_map = BTreeMap::new();
    nested_map.insert("n".to_string(), ResultCell::Node(b.clone()));

    let result = grax::CollectedResultSet {
        columns: vec!["node".to_string(), "path".to_string(), "map".to_string()],
        rows: vec![vec![
            ResultCell::Node(a.clone()),
            ResultCell::Path(path_snapshot),
            ResultCell::Map(nested_map),
        ]],
    };

    // Materialize while the transaction is still live -- every referenced name/record is newly
    // interned inside this same, still-uncommitted transaction.
    let presentation = materialize_table(&result, Duration::from_micros(1_500), &txn).unwrap();
    txn.commit().unwrap();

    let table = render_table(&presentation);
    assert_eq!(
        table,
        "node                   | path                                                                 | map\n\
         (:Person {name:\"Ada\"}) | (:Person {name:\"Ada\"})-[:KNOWS {since:2020}]->(:Person {name:\"Bob\"}) | {\"n\": (:Person {name:\"Bob\"})}\n\n\
         Rows: 1 | Elapsed: 1.5ms"
    );

    let expected_db_id = database.handle().storage().database_id();

    // `render_json`/`render_ndjson` take raw columns/wire-rows (not `&TablePresentation`), so a
    // caller that wants JSON/NDJSON from an already-materialized `TablePresentation` extracts the
    // wire cells itself, matching `Story 5`'s own "one materialized value, three formats" claim.
    let wire_rows: Vec<Vec<grax_wire::WireCell>> = presentation
        .rows
        .iter()
        .map(|row| row.iter().map(|cell| cell.wire.clone()).collect())
        .collect();

    let json = render_json(&presentation.columns, &wire_rows).unwrap();
    let decoded: grax_wire::WireResponse = grax_wire::from_json(&json).unwrap();
    let (columns, rows, stats) = match decoded.body {
        grax_wire::WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => (columns, rows, stats),
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    };
    assert_eq!(columns, vec!["node", "path", "map"]);
    assert_eq!(rows.len(), 1);
    assert_eq!(stats.rows_returned, 1);
    assert_full_row_content(&rows[0], expected_db_id, a.id, b.id, e.id);

    let ndjson = render_ndjson(&presentation.columns, &wire_rows).unwrap();
    let lines: Vec<&str> = ndjson.lines().collect();
    assert_eq!(lines.len(), 3, "header + 1 row + stats");
    let header: grax_wire::WireNdjsonRecord = grax_wire::from_json(lines[0]).unwrap();
    match header {
        grax_wire::WireNdjsonRecord::Header(h) => {
            assert_eq!(h.columns, vec!["node", "path", "map"])
        }
        other => panic!("expected WireNdjsonRecord::Header, got {other:?}"),
    }
    let row: grax_wire::WireNdjsonRecord = grax_wire::from_json(lines[1]).unwrap();
    match row {
        grax_wire::WireNdjsonRecord::Row(r) => {
            assert_full_row_content(&r.values, expected_db_id, a.id, b.id, e.id)
        }
        other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
    }
    let ndjson_terminal: grax_wire::WireNdjsonRecord = grax_wire::from_json(lines[2]).unwrap();
    match ndjson_terminal {
        grax_wire::WireNdjsonRecord::Terminal(envelope) => match envelope.body {
            grax_wire::WireTerminalBody::Clean { stats } => assert_eq!(stats.rows_returned, 1),
            other => panic!("expected a Clean terminal body, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Terminal, got {other:?}"),
    }

    drop(lines);
    drop(ndjson);
    drop(rows);
    drop(columns);
    drop(wire_rows);
    drop(json);
    drop(table);
    drop(presentation);
    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 1: the timing-aware renderers share the exact same
/// "materialize while live, render after the view is gone" property already proven above for the
/// default-on renderers -- `TimingSelection` is a presentation choice, not a storage-lifetime one.
#[test]
fn timed_renderers_also_survive_a_committed_transaction() {
    let database = database("timed-committed");
    let mut txn = database.handle().begin_write().unwrap();

    let created = txn
        .run("CREATE (a:Person {name: \"Ada\"}) RETURN a", HashMap::new())
        .unwrap();

    let result = grax::CollectedResultSet {
        columns: vec!["node".to_string()],
        rows: created.rows,
    };

    let presentation = materialize_table(&result, Duration::from_micros(1_500), &txn).unwrap();
    txn.commit().unwrap();

    let timing_off = grax_cli::render_table_timed(&presentation, grax_cli::TimingSelection::Off);
    assert!(
        !timing_off.contains("Elapsed"),
        "timing off must render with no dangling-borrow failure and no elapsed component, got: \
         {timing_off:?}"
    );
    let timing_on = grax_cli::render_table_timed(&presentation, grax_cli::TimingSelection::On);
    assert_eq!(timing_on, render_table(&presentation));

    drop(timing_on);
    drop(timing_off);
    drop(presentation);
    drop(result);
    database.close().unwrap();
}

/// Assert the complete decoded content of one row -- entity labels/properties, database identity,
/// path node/edge ids, and the nested map's own entity -- not merely row/column counts, so this
/// proves the actually-resolved content survived, not just output of the right shape.
fn assert_full_row_content(
    row: &[grax_wire::WireCell],
    expected_db: grax::DatabaseId,
    a_id: grax::NodeId,
    b_id: grax::NodeId,
    e_id: grax::EdgeId,
) {
    let grax_wire::WireCell::Node(node) = &row[0] else {
        panic!("expected a WireCell::Node in column 0, got {:?}", row[0]);
    };
    assert_eq!(node.db, expected_db);
    assert_eq!(node.id, a_id);
    assert_eq!(node.labels, vec!["Person".to_string()]);
    assert_eq!(
        node.props.get("name"),
        Some(&grax_wire::WireCell::Str("Ada".to_string()))
    );

    let grax_wire::WireCell::Path(path) = &row[1] else {
        panic!("expected a WireCell::Path in column 1, got {:?}", row[1]);
    };
    assert_eq!(path.db, expected_db);
    assert_eq!(path.nodes, vec![a_id, b_id]);
    assert_eq!(path.edges, vec![e_id]);

    let grax_wire::WireCell::Map(map) = &row[2] else {
        panic!("expected a WireCell::Map in column 2, got {:?}", row[2]);
    };
    let grax_wire::WireCell::Node(nested_node) = map.get("n").expect("expected key \"n\"") else {
        panic!("expected a WireCell::Node under key \"n\", got {:?}", map);
    };
    assert_eq!(nested_node.id, b_id);
    assert_eq!(nested_node.labels, vec!["Person".to_string()]);
    assert_eq!(
        nested_node.props.get("name"),
        Some(&grax_wire::WireCell::Str("Bob".to_string()))
    );
}

/// Same proof for a rolled-back transaction: the presentation was materialized from data that never
/// became durable, but rendering it afterward still succeeds -- rollback discards the storage view,
/// not the already-owned presentation.
#[test]
fn table_result_survives_rolled_back_transaction() {
    let database = database("rolled-back");
    let mut txn = database.handle().begin_write().unwrap();

    let created = txn
        .run(
            "CREATE (c:Person {name: \"Carol\"}) RETURN c",
            HashMap::new(),
        )
        .unwrap();

    let result = grax::CollectedResultSet {
        columns: vec!["node".to_string()],
        rows: created.rows,
    };

    let presentation = materialize_table(&result, Duration::ZERO, &txn).unwrap();
    txn.rollback();

    let table = render_table(&presentation);
    assert_eq!(
        table,
        "node\n(:Person {name:\"Carol\"})\n\nRows: 1 | Elapsed: 0ns"
    );

    drop(table);
    drop(presentation);
    drop(result);
    database.close().unwrap();
}

/// A `DdlPresentation` never touches storage at construction, so it trivially survives a fully
/// dropped `Database` -- included for AC3's explicit "DDL... result" wording. Constructed *before*
/// the database is dropped, so this genuinely spans the drop boundary (a `DdlPresentation` built
/// only after the drop would prove nothing). Covers every `WireIndexJobState` variant (Phase 6
/// Slice 5, sub-slice 5c, Story 1's own "tests cover every job state" requirement, added when
/// `DdlPresentation.state` was retyped from the embedded engine's own `grax_core::IndexJobState` to
/// the wire-owned `grax_wire::WireIndexJobState` shared with a decoded remote response).
#[test]
fn ddl_presentation_survives_dropped_database_for_every_job_state() {
    let database = database("ddl");

    let states = [
        (grax_wire::WireIndexJobState::Building, "BUILDING"),
        (grax_wire::WireIndexJobState::Online, "ONLINE"),
        (grax_wire::WireIndexJobState::Failed, "FAILED"),
        (grax_wire::WireIndexJobState::Cancelled, "CANCELLED"),
        (grax_wire::WireIndexJobState::Dropping, "DROPPING"),
        (grax_wire::WireIndexJobState::Removed, "REMOVED"),
    ];
    let presentations: Vec<DdlPresentation> = states
        .iter()
        .map(|(state, _)| DdlPresentation {
            job_id: 7,
            index_id: 3,
            generation: 1,
            state: *state,
        })
        .collect();

    database.close().unwrap();

    for (presentation, (state, name)) in presentations.iter().zip(states.iter()) {
        assert_eq!(
            render_ddl_table(presentation),
            format!("Job 7: index_id=3 generation=1 state={name}"),
            "table text mismatch for state {state:?}"
        );

        let json = render_ddl_json(presentation).unwrap();
        let decoded: grax_wire::WireResponse = grax_wire::from_json(&json).unwrap();
        match decoded.body {
            grax_wire::WireResponseBody::Ddl {
                job_id,
                index_id,
                generation,
                state: decoded_state,
            } => {
                assert_eq!(job_id, 7);
                assert_eq!(index_id, 3);
                assert_eq!(generation, 1);
                assert_eq!(decoded_state, *state);
            }
            other => panic!("expected WireResponseBody::Ddl, got {other:?}"),
        }

        assert_eq!(
            render_ddl_ndjson(presentation).unwrap(),
            json,
            "ndjson must equal json for state {state:?}"
        );
    }
}

/// The payload-free `Committed` acknowledgement's renderers need no presentation struct (there is no
/// payload to carry) and no backing storage view at all, so there is nothing to "survive" a database
/// drop -- included alongside the DDL tests above for parity, proving the literal table text and the
/// exact decoded wire shape (not merely that the JSON parses).
#[test]
fn committed_renders_the_literal_word_and_the_exact_wire_shape_in_every_format() {
    assert_eq!(render_committed_table(), "Committed");

    let json = render_committed_json().unwrap();
    let decoded: grax_wire::WireResponse = grax_wire::from_json(&json).unwrap();
    assert_eq!(decoded.body, grax_wire::WireResponseBody::Committed);
    assert_eq!(decoded.format_version, grax_wire::WireVersion::CURRENT);

    assert_eq!(render_committed_ndjson().unwrap(), json);
}
