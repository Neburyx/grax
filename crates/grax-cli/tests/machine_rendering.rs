//! Integration tests for the canonical JSON and NDJSON machine-rendering seam (Phase 6
//! Sub-slice 3a, Stories S1–S6).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use grax::{
    CollectedResultSet, DatabaseId, EdgeId, NodeId, PathSnapshot, PropMap, ResultCell, Value,
};
use grax_cli::{render_json_from_storage, render_ndjson_from_storage, MachineRenderError};
use grax_storage::{Database, StorageError, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    from_json, WireCell, WireError, WireNdjsonRecord, WireResponse, WireResponseBody,
    WireTerminalBody, WireVersion,
};

#[path = "support/mod.rs"]
mod support;
use support::database as support_database;
use support::presentation as support_presentation;

/// A fresh no-op observation tap for this file's tests, which prove JSON/NDJSON-rendering
/// behavior, not the observation tap itself (Phase 6 Slice 7, sub-slice 7a, Story 4).
fn discard_tap() -> grax_cli::ObservationTap {
    grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
}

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

/// AC1 — both versioned contracts preserve identical columns, ordered rows, and logical cell
/// meanings for a scalar-only `CollectedResultSet`.
#[test]
fn json_and_ndjson_preserve_ordered_rows_and_columns() {
    let database = temporary_database("parity");
    let db = database.handle();

    let result = CollectedResultSet {
        columns: vec!["x".to_string(), "y".to_string()],
        rows: vec![
            vec![
                ResultCell::Value(Value::Int(42)),
                ResultCell::Value(Value::Str("hello".to_string())),
            ],
            vec![
                ResultCell::Value(Value::Bool(true)),
                ResultCell::Value(Value::Null),
            ],
        ],
    };

    // ── JSON path ────────────────────────────────────────────────────────────────────
    let json = render_json_from_storage(&result, db, &discard_tap())
        .expect("render_json_from_storage failed");
    let decoded: WireResponse = from_json(&json).expect("from_json::<WireResponse> failed");

    assert_eq!(decoded.format_version, WireVersion::CURRENT);

    let (columns, rows, stats) = match decoded.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => (columns, rows, stats),
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    };
    assert_eq!(columns, vec!["x", "y"]);
    assert_eq!(rows.len(), 2);
    assert_eq!(stats.rows_returned, 2);

    // Row 0: Int(42), Str("hello")
    assert_eq!(rows[0][0], WireCell::Int(42));
    assert_eq!(rows[0][1], WireCell::Str("hello".to_string()));

    // Row 1: Bool(true), Null
    assert_eq!(rows[1][0], WireCell::Bool(true));
    assert_eq!(rows[1][1], WireCell::Null);

    // ── NDJSON path ───────────────────────────────────────────────────────────────────
    let ndjson = render_ndjson_from_storage(&result, db, &discard_tap())
        .expect("render_ndjson_from_storage failed");

    let lines: Vec<&str> = ndjson.split('\n').filter(|l| !l.is_empty()).collect();
    // 1 header + 2 rows + 1 stats
    assert_eq!(lines.len(), 4, "expected 4 NDJSON lines, got: {ndjson:?}");

    // Header line
    let header: WireNdjsonRecord =
        from_json(lines[0]).expect("from_json::<WireNdjsonRecord> on header failed");
    match header {
        WireNdjsonRecord::Header(h) => {
            assert_eq!(h.format_version, WireVersion::CURRENT);
            assert_eq!(h.columns, vec!["x", "y"]);
        }
        other => panic!("expected WireNdjsonRecord::Header, got {other:?}"),
    }

    // Row 0 line
    let row0: WireNdjsonRecord =
        from_json(lines[1]).expect("from_json::<WireNdjsonRecord> on row0 failed");
    match row0 {
        WireNdjsonRecord::Row(r) => {
            assert_eq!(r.values[0], WireCell::Int(42));
            assert_eq!(r.values[1], WireCell::Str("hello".to_string()));
        }
        other => panic!("expected WireNdjsonRecord::Row for row0, got {other:?}"),
    }

    // Row 1 line
    let row1: WireNdjsonRecord =
        from_json(lines[2]).expect("from_json::<WireNdjsonRecord> on row1 failed");
    match row1 {
        WireNdjsonRecord::Row(r) => {
            assert_eq!(r.values[0], WireCell::Bool(true));
            assert_eq!(r.values[1], WireCell::Null);
        }
        other => panic!("expected WireNdjsonRecord::Row for row1, got {other:?}"),
    }

    // Terminal line
    let terminal_rec: WireNdjsonRecord =
        from_json(lines[3]).expect("from_json::<WireNdjsonRecord> on terminal failed");
    match terminal_rec {
        WireNdjsonRecord::Terminal(envelope) => match envelope.body {
            WireTerminalBody::Clean { stats } => {
                assert_eq!(stats.rows_returned, 2);
            }
            other => panic!("expected a Clean terminal body, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Terminal, got {other:?}"),
    }

    drop(lines);
    drop(ndjson);
    drop(rows);
    drop(columns);
    let _ = stats;
    drop(json);
    drop(result);
    database.close().unwrap();
}

/// AC2 — the complete recursive `ResultCell` model, including entities nested inside `List` and
/// `Map` containers, crosses the canonical `grax-wire` conversion boundary.
///
/// The result set contains **only** nested-container columns (no top-level entity cells), so every
/// label, reltype, and property-key ID is discovered exclusively through the `List` and `Map`
/// recursion arms of `ReferencedIds::visit`. Deleting either arm would leave those IDs
/// unregistered and cause `UnresolvedName` on conversion.
#[test]
fn entity_cells_resolve_through_catalog() {
    // Phase 6 Slice 8, sub-slice 8b, Story 2: the temp-database lifecycle is the same
    // `tests/support/database.rs` fixture the `phase6_snap` canonical witnesses consume, rather
    // than an independently drifting local `tmp()`/`cleanup()` pair. This test's own self-loop
    // graph shape (Ada `KNOWS` Ada) is specific to proving container-only entity recursion, so it
    // is not itself hoisted into the shared `AdaKnowsBobIds` seeding helper.
    let temp = support_database::TempDb::create("entity");
    let db = &temp.db;

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name_key = w.intern_propkey("name").unwrap();
    let since_key = w.intern_propkey("since").unwrap();

    let mut node_props = PropMap::new();
    node_props.insert(name_key, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], node_props).unwrap();

    let mut edge_props = PropMap::new();
    edge_props.insert(since_key, Value::Int(2020));
    let ada_knows_ada = w.create_edge(ada, ada, knows, edge_props).unwrap();
    w.commit().unwrap();

    // Two independent snapshots — one for the List column, one for the Map column.
    let ada_snap = db.node(ada).unwrap().unwrap();
    let edge_snap = db.edge(ada_knows_ada).unwrap().unwrap();

    // Expected property maps reused across JSON and NDJSON assertions.
    let mut node_expected_props = BTreeMap::new();
    node_expected_props.insert("name".to_string(), WireCell::Str("Ada".to_string()));
    let mut edge_expected_props = BTreeMap::new();
    edge_expected_props.insert("since".to_string(), WireCell::Int(2020));

    let mut map_val = BTreeMap::new();
    map_val.insert("rel".to_string(), ResultCell::Edge(edge_snap));

    // No top-level entity cells — all entity IDs are discovered only through container recursion.
    let result = CollectedResultSet {
        columns: vec!["list_n".to_string(), "map_e".to_string()],
        rows: vec![vec![
            ResultCell::List(vec![ResultCell::Node(ada_snap)]),
            ResultCell::Map(map_val),
        ]],
    };

    // Helper to assert one node wire-cell.
    let assert_wire_node = |cell: &WireCell, node_props: &BTreeMap<String, WireCell>| match cell {
        WireCell::Node(n) => {
            assert_eq!(n.labels, vec!["Person"]);
            assert_eq!(&n.props, node_props);
        }
        other => panic!("expected WireCell::Node, got {other:?}"),
    };

    // Helper to assert one edge wire-cell.
    let assert_wire_edge = |cell: &WireCell, edge_props: &BTreeMap<String, WireCell>| match cell {
        WireCell::Edge(e) => {
            assert_eq!(e.ty, "KNOWS");
            assert_eq!(&e.props, edge_props);
        }
        other => panic!("expected WireCell::Edge, got {other:?}"),
    };

    // ── JSON path ─────────────────────────────────────────────────────────────────────
    let json = render_json_from_storage(&result, db, &support_presentation::discard_tap())
        .expect("render_json_from_storage failed");
    let decoded: WireResponse = from_json(&json).expect("from_json::<WireResponse> failed");

    let (_, rows, stats) = match decoded.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => (columns, rows, stats),
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    };
    assert_eq!(stats.rows_returned, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 2);

    // col 0: List containing a Node
    match &rows[0][0] {
        WireCell::List(items) => {
            assert_eq!(items.len(), 1);
            assert_wire_node(&items[0], &node_expected_props);
        }
        other => panic!("expected WireCell::List for list_n, got {other:?}"),
    }
    // col 1: Map containing an Edge under key "rel"
    match &rows[0][1] {
        WireCell::Map(map) => {
            assert_eq!(map.len(), 1);
            assert_wire_edge(
                map.get("rel").expect("key 'rel' missing"),
                &edge_expected_props,
            );
        }
        other => panic!("expected WireCell::Map for map_e, got {other:?}"),
    }

    // ── NDJSON path ───────────────────────────────────────────────────────────────────
    let ndjson = render_ndjson_from_storage(&result, db, &support_presentation::discard_tap())
        .expect("render_ndjson_from_storage failed");
    let lines: Vec<&str> = ndjson.split('\n').filter(|l| !l.is_empty()).collect();
    // 1 header + 1 row + 1 stats
    assert_eq!(lines.len(), 3, "expected 3 NDJSON lines, got: {ndjson:?}");

    let row_rec: WireNdjsonRecord =
        from_json(lines[1]).expect("from_json::<WireNdjsonRecord> on row failed");
    match row_rec {
        WireNdjsonRecord::Row(r) => {
            assert_eq!(r.values.len(), 2);
            match &r.values[0] {
                WireCell::List(items) => {
                    assert_eq!(items.len(), 1);
                    assert_wire_node(&items[0], &node_expected_props);
                }
                other => panic!("expected WireCell::List in NDJSON row, got {other:?}"),
            }
            match &r.values[1] {
                WireCell::Map(map) => {
                    assert_wire_edge(
                        map.get("rel").expect("key 'rel' missing in NDJSON"),
                        &edge_expected_props,
                    );
                }
                other => panic!("expected WireCell::Map in NDJSON row, got {other:?}"),
            }
        }
        other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
    }
}

/// AC3 — non-native wire values (large ints, special floats, negative zero, bytes, reserved-key
/// maps) preserve their canonical tagged encoding and round-trip faithfully.
#[test]
fn tagged_special_values_round_trip() {
    let database = temporary_database("tagged");
    let db = database.handle();

    let mut reserved_map = BTreeMap::new();
    reserved_map.insert("$grax:x".to_string(), Value::Int(1));

    let result = CollectedResultSet {
        columns: vec![
            "large_pos".to_string(),
            "large_neg".to_string(),
            "nan".to_string(),
            "pos_inf".to_string(),
            "neg_inf".to_string(),
            "neg_zero".to_string(),
            "bytes".to_string(),
            "map_reserved".to_string(),
        ],
        rows: vec![vec![
            ResultCell::Value(Value::Int(9_007_199_254_740_992_i64)),
            ResultCell::Value(Value::Int(-9_007_199_254_740_992_i64)),
            ResultCell::Value(Value::Float(f64::NAN)),
            ResultCell::Value(Value::Float(f64::INFINITY)),
            ResultCell::Value(Value::Float(f64::NEG_INFINITY)),
            ResultCell::Value(Value::Float(-0.0_f64)),
            ResultCell::Value(Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF])),
            ResultCell::Value(Value::Map(reserved_map)),
        ]],
    };

    // Helper: assert a float cell by bit-pattern (handles NaN, -0.0).
    let assert_float = |cell: &WireCell, expected: f64| match cell {
        WireCell::Float(f) => assert_eq!(
            f.to_bits(),
            expected.to_bits(),
            "float bit-pattern mismatch: got {f} expected {expected}"
        ),
        other => panic!("expected WireCell::Float, got {other:?}"),
    };

    // ── JSON path ─────────────────────────────────────────────────────────────────────
    let json = render_json_from_storage(&result, db, &discard_tap())
        .expect("render_json_from_storage failed");
    // Layer 1: raw envelope assertions — confirm the canonical tags are actually emitted.
    assert!(
        json.contains(r#""$grax":"int""#),
        "expected int tag in JSON"
    );
    assert!(
        json.contains("9007199254740992"),
        "expected large_pos value in JSON"
    );
    assert!(
        json.contains("-9007199254740992"),
        "expected large_neg value in JSON"
    );
    assert!(
        json.contains(r#""$grax":"f64""#),
        "expected f64 tag in JSON"
    );
    assert!(
        json.contains(r#""v":"nan""#),
        "expected nan spelling in JSON"
    );
    assert!(
        json.contains(r#""v":"inf""#),
        "expected +inf spelling in JSON"
    );
    assert!(
        json.contains(r#""v":"-inf""#),
        "expected -inf spelling in JSON"
    );
    assert!(json.contains(r#""v":"-0""#), "expected -0 spelling in JSON");
    assert!(
        json.contains(r#""$grax":"bytes""#),
        "expected bytes tag in JSON"
    );
    assert!(
        json.contains(r#""$grax":"map""#),
        "expected map tag in JSON"
    );
    let decoded: WireResponse = from_json(&json).expect("from_json::<WireResponse> failed");
    let (_, rows, stats) = match decoded.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => (columns, rows, stats),
        other => panic!("expected Rows, got {other:?}"),
    };
    assert_eq!(stats.rows_returned, 1);
    let r = &rows[0];
    assert_eq!(r[0], WireCell::Int(9_007_199_254_740_992_i64));
    assert_eq!(r[1], WireCell::Int(-9_007_199_254_740_992_i64));
    assert_float(&r[2], f64::NAN);
    assert_float(&r[3], f64::INFINITY);
    assert_float(&r[4], f64::NEG_INFINITY);
    assert_float(&r[5], -0.0_f64);
    assert_eq!(r[6], WireCell::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]));
    match &r[7] {
        WireCell::Map(m) => {
            let mut expected_json_map: BTreeMap<String, WireCell> = BTreeMap::new();
            expected_json_map.insert("$grax:x".to_string(), WireCell::Int(1));
            assert_eq!(m, &expected_json_map, "map_reserved map mismatch in JSON");
        }
        other => panic!("expected WireCell::Map for map_reserved, got {other:?}"),
    }

    // ── NDJSON path ───────────────────────────────────────────────────────────────────
    let ndjson = render_ndjson_from_storage(&result, db, &discard_tap())
        .expect("render_ndjson_from_storage failed");
    // Layer 1: raw envelope assertions on the NDJSON string.
    assert!(
        ndjson.contains(r#""$grax":"int""#),
        "expected int tag in NDJSON"
    );
    assert!(
        ndjson.contains("9007199254740992"),
        "expected large_pos value in NDJSON"
    );
    assert!(
        ndjson.contains("-9007199254740992"),
        "expected large_neg value in NDJSON"
    );
    assert!(
        ndjson.contains(r#""$grax":"f64""#),
        "expected f64 tag in NDJSON"
    );
    assert!(
        ndjson.contains(r#""v":"nan""#),
        "expected nan spelling in NDJSON"
    );
    assert!(
        ndjson.contains(r#""v":"inf""#),
        "expected +inf spelling in NDJSON"
    );
    assert!(
        ndjson.contains(r#""v":"-inf""#),
        "expected -inf spelling in NDJSON"
    );
    assert!(
        ndjson.contains(r#""v":"-0""#),
        "expected -0 spelling in NDJSON"
    );
    assert!(
        ndjson.contains(r#""$grax":"bytes""#),
        "expected bytes tag in NDJSON"
    );
    assert!(
        ndjson.contains(r#""$grax":"map""#),
        "expected map tag in NDJSON"
    );
    let lines: Vec<&str> = ndjson.split('\n').filter(|l| !l.is_empty()).collect();
    assert_eq!(lines.len(), 3, "expected 3 NDJSON lines");
    let row_rec: WireNdjsonRecord = from_json(lines[1]).expect("row parse failed");
    match row_rec {
        WireNdjsonRecord::Row(r) => {
            assert_eq!(r.values.len(), 8);
            assert_eq!(r.values[0], WireCell::Int(9_007_199_254_740_992_i64));
            assert_eq!(r.values[1], WireCell::Int(-9_007_199_254_740_992_i64));
            assert_float(&r.values[2], f64::NAN);
            assert_float(&r.values[3], f64::INFINITY);
            assert_float(&r.values[4], f64::NEG_INFINITY);
            assert_float(&r.values[5], -0.0_f64);
            assert_eq!(r.values[6], WireCell::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]));
            match &r.values[7] {
                WireCell::Map(m) => {
                    let mut expected_ndjson_map: BTreeMap<String, WireCell> = BTreeMap::new();
                    expected_ndjson_map.insert("$grax:x".to_string(), WireCell::Int(1));
                    assert_eq!(
                        m, &expected_ndjson_map,
                        "map_reserved map mismatch in NDJSON"
                    );
                }
                other => panic!("expected WireCell::Map in NDJSON, got {other:?}"),
            }
        }
        other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
    }

    drop(lines);
    drop(ndjson);
    drop(rows);
    let _ = stats;
    drop(json);
    drop(result);
    database.close().unwrap();
}

/// AC3 (ADR-043) — node, edge, and path wire values carry the correct database UUID after render
/// and round-trip.
#[test]
fn entity_db_identity_is_preserved() {
    let database = temporary_database("dbid");
    let db = database.handle();
    let expected_db: DatabaseId = db.database_id();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name_key = w.intern_propkey("name").unwrap();

    let mut node_props = PropMap::new();
    node_props.insert(name_key, Value::Str("Ada".to_string()));
    let ada: NodeId = w.create_node(vec![person], node_props).unwrap();
    let edge_id = w.create_edge(ada, ada, knows, PropMap::new()).unwrap();
    w.commit().unwrap();

    let ada_snap = db.node(ada).unwrap().unwrap();
    let edge_snap = db.edge(edge_id).unwrap().unwrap();
    // A 1-edge path requires 2 nodes (start + end, both `ada` for a self-loop).
    let path_snap = PathSnapshot {
        db: expected_db,
        nodes: vec![ada, ada],
        edges: vec![edge_id],
    };

    let result = CollectedResultSet {
        columns: vec!["n".to_string(), "e".to_string(), "p".to_string()],
        rows: vec![vec![
            ResultCell::Node(ada_snap),
            ResultCell::Edge(edge_snap),
            ResultCell::Path(path_snap),
        ]],
    };

    // ── JSON path ─────────────────────────────────────────────────────────────────────
    let json = render_json_from_storage(&result, db, &discard_tap())
        .expect("render_json_from_storage failed");
    let decoded: WireResponse = from_json(&json).expect("from_json failed");
    let (_, rows, _) = match decoded.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => (columns, rows, stats),
        other => panic!("expected Rows, got {other:?}"),
    };
    let r = &rows[0];
    match &r[0] {
        WireCell::Node(n) => {
            assert_eq!(n.db, expected_db, "node db mismatch");
            assert_eq!(n.id, ada, "node id mismatch");
        }
        other => panic!("expected WireCell::Node, got {other:?}"),
    }
    match &r[1] {
        WireCell::Edge(e) => {
            assert_eq!(e.db, expected_db, "edge db mismatch");
            assert_eq!(e.id, edge_id, "edge id mismatch");
            assert_eq!(e.src, ada);
            assert_eq!(e.dst, ada);
        }
        other => panic!("expected WireCell::Edge, got {other:?}"),
    }
    match &r[2] {
        WireCell::Path(p) => {
            assert_eq!(p.db, expected_db, "path db mismatch");
            assert_eq!(p.nodes, vec![ada, ada]);
            assert_eq!(p.edges, vec![edge_id]);
        }
        other => panic!("expected WireCell::Path, got {other:?}"),
    }

    // ── NDJSON path ───────────────────────────────────────────────────────────────────
    let ndjson = render_ndjson_from_storage(&result, db, &discard_tap())
        .expect("render_ndjson_from_storage failed");
    let lines: Vec<&str> = ndjson.split('\n').filter(|l| !l.is_empty()).collect();
    assert_eq!(lines.len(), 3);
    let row_rec: WireNdjsonRecord = from_json(lines[1]).expect("row parse failed");
    match row_rec {
        WireNdjsonRecord::Row(r) => {
            match &r.values[0] {
                WireCell::Node(n) => {
                    assert_eq!(n.db, expected_db);
                    assert_eq!(n.id, ada);
                }
                other => panic!("expected WireCell::Node in NDJSON, got {other:?}"),
            }
            match &r.values[1] {
                WireCell::Edge(e) => {
                    assert_eq!(e.db, expected_db);
                    assert_eq!(e.id, edge_id);
                    assert_eq!(e.src, ada);
                    assert_eq!(e.dst, ada);
                }
                other => panic!("expected WireCell::Edge in NDJSON, got {other:?}"),
            }
            match &r.values[2] {
                WireCell::Path(p) => {
                    assert_eq!(p.db, expected_db);
                    assert_eq!(p.nodes, vec![ada, ada]);
                    assert_eq!(p.edges, vec![edge_id]);
                }
                other => panic!("expected WireCell::Path in NDJSON, got {other:?}"),
            }
        }
        other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
    }

    drop(lines);
    drop(ndjson);
    drop(rows);
    drop(json);
    drop(result);
    database.close().unwrap();
}

/// AC4 — zero-row (empty) result produces valid machine output under both wire contracts.
///
/// Single-row coverage: S2/S3 tests. Multi-row coverage: S1 test.
#[test]
fn empty_result_produces_valid_machine_output() {
    let database = temporary_database("empty");
    let db = database.handle();

    let result = CollectedResultSet {
        columns: vec!["x".to_string()],
        rows: vec![],
    };

    // ── JSON path ─────────────────────────────────────────────────────────────────────
    let json = render_json_from_storage(&result, db, &discard_tap())
        .expect("render_json_from_storage failed");
    let decoded: WireResponse = from_json(&json).expect("from_json::<WireResponse> failed");
    assert_eq!(decoded.format_version, WireVersion::CURRENT);
    let (columns, rows, stats) = match decoded.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => (columns, rows, stats),
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    };
    assert_eq!(columns, vec!["x"]);
    assert_eq!(rows.len(), 0, "expected zero rows in JSON");
    assert_eq!(stats.rows_returned, 0);

    // ── NDJSON path ───────────────────────────────────────────────────────────────────
    let ndjson = render_ndjson_from_storage(&result, db, &discard_tap())
        .expect("render_ndjson_from_storage failed");
    let lines: Vec<&str> = ndjson.split('\n').filter(|l| !l.is_empty()).collect();
    // Zero rows: header line + stats line only (no row lines).
    assert_eq!(
        lines.len(),
        2,
        "expected 2 NDJSON lines for empty result, got: {ndjson:?}"
    );
    let header: WireNdjsonRecord = from_json(lines[0]).expect("header parse failed");
    match header {
        WireNdjsonRecord::Header(h) => {
            assert_eq!(h.format_version, WireVersion::CURRENT);
            assert_eq!(h.columns, vec!["x"]);
        }
        other => panic!("expected WireNdjsonRecord::Header, got {other:?}"),
    }
    let terminal_rec: WireNdjsonRecord = from_json(lines[1]).expect("terminal parse failed");
    match terminal_rec {
        WireNdjsonRecord::Terminal(envelope) => match envelope.body {
            WireTerminalBody::Clean { stats } => {
                assert_eq!(stats.rows_returned, 0);
            }
            other => panic!("expected a Clean terminal body, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Terminal, got {other:?}"),
    }

    drop(lines);
    drop(ndjson);
    drop(rows);
    drop(columns);
    let _ = stats;
    drop(json);
    drop(result);
    database.close().unwrap();
}

/// AC5 — machine-rendering failure returns a typed error; there is no fallback to table format.
///
/// Uses the cross-database trick: a node snapshot from db_write is rendered against db_render,
/// whose empty catalog cannot resolve the node's label ID. The render returns
/// `Err(MachineRenderError::Conversion(...))` rather than panicking or producing table output.
#[test]
fn presentation_failure_returns_error_not_table() {
    // db_write: create a Person node.
    let write_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("fail-write").unwrap());
    let database_write =
        OwnedTemporaryDatabase::create(&write_authority, |path| Database::create(path)).unwrap();
    let db_write = database_write.handle();
    let w = db_write.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let mut props = PropMap::new();
    props.insert(
        w.intern_propkey("name").unwrap(),
        Value::Str("Ada".to_string()),
    );
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();
    let ada_snap = db_write.node(ada).unwrap().unwrap();
    drop(database_write);

    // db_render: fresh empty database — "Person" label ID is not in its catalog.
    let database_render = temporary_database("fail-render");
    let db_render = database_render.handle();

    let result = CollectedResultSet {
        columns: vec!["n".to_string()],
        rows: vec![vec![ResultCell::Node(ada_snap)]],
    };

    // JSON path: must return Err(Conversion(UnresolvedName)), not Ok(table_string).
    let json_err = render_json_from_storage(&result, db_render, &discard_tap()).unwrap_err();
    match json_err {
        MachineRenderError::Conversion(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "label");
            assert_eq!(id, person.get());
        }
        other => panic!("expected MachineRenderError::Conversion(UnresolvedName), got {other:?}"),
    }

    // NDJSON path: same failure contract.
    let ndjson_err = render_ndjson_from_storage(&result, db_render, &discard_tap()).unwrap_err();
    match ndjson_err {
        MachineRenderError::Conversion(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "label");
            assert_eq!(id, person.get());
        }
        other => panic!("expected MachineRenderError::Conversion(UnresolvedName), got {other:?}"),
    }

    drop(result);
    write_authority.checked_cleanup().unwrap();
    database_render.close().unwrap();
}

/// `MachineRenderError::Storage` is returned when the database cannot open a catalog read slot —
/// not silently swallowed or aliased to a conversion error.
#[test]
fn storage_failure_propagates_as_machine_render_error() {
    // Allow only one concurrent read transaction so we can exhaust the slot.
    let database = temporary_database_with_limits(
        "storage-fail",
        WriteLimits {
            max_open_read_txns: 1,
            ..Default::default()
        },
    );
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let mut props = PropMap::new();
    props.insert(
        w.intern_propkey("name").unwrap(),
        Value::Str("Ada".to_string()),
    );
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();
    // Snapshot read releases its slot before returning the owned NodeSnapshot.
    let ada_snap = db.node(ada).unwrap().unwrap();

    // Hold the single read slot open; build_resolver's catalog() will fail to acquire another.
    let _held = db.begin_read().unwrap();

    let result = CollectedResultSet {
        columns: vec!["n".to_string()],
        rows: vec![vec![ResultCell::Node(ada_snap)]],
    };

    // JSON path: catalog() hits the slot cap → StorageError::Busy → MachineRenderError::Storage.
    let json_err = render_json_from_storage(&result, db, &discard_tap()).unwrap_err();
    match json_err {
        MachineRenderError::Storage(StorageError::Busy { .. }) => {}
        other => panic!("expected MachineRenderError::Storage(Busy), got {other:?}"),
    }

    // NDJSON path: same failure contract.
    let ndjson_err = render_ndjson_from_storage(&result, db, &discard_tap()).unwrap_err();
    match ndjson_err {
        MachineRenderError::Storage(StorageError::Busy { .. }) => {}
        other => panic!("expected MachineRenderError::Storage(Busy), got {other:?}"),
    }

    drop(_held);
    drop(result);
    database.close().unwrap();
}

/// A `PathSnapshot` with `nodes.len() != edges.len() + 1` violates the `WirePath` invariant and
/// returns `Err(MachineRenderError::Conversion(WireError::InvalidEntity))`. Paths require no
/// catalog name resolution, so a fresh database suffices.
#[test]
fn invalid_path_returns_conversion_error() {
    let database = temporary_database("invalid-path");
    let db = database.handle();

    // 1 node, 1 edge violates nodes.len() == edges.len() + 1.
    let path_snap = PathSnapshot {
        db: db.database_id(),
        nodes: vec![NodeId(1)],
        edges: vec![EdgeId(1)],
    };

    let result = CollectedResultSet {
        columns: vec!["p".to_string()],
        rows: vec![vec![ResultCell::Path(path_snap)]],
    };

    // JSON path.
    let json_err = render_json_from_storage(&result, db, &discard_tap()).unwrap_err();
    match json_err {
        MachineRenderError::Conversion(WireError::InvalidEntity) => {}
        other => panic!("expected MachineRenderError::Conversion(InvalidEntity), got {other:?}"),
    }

    // NDJSON path.
    let ndjson_err = render_ndjson_from_storage(&result, db, &discard_tap()).unwrap_err();
    match ndjson_err {
        MachineRenderError::Conversion(WireError::InvalidEntity) => {}
        other => panic!("expected MachineRenderError::Conversion(InvalidEntity), got {other:?}"),
    }

    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5a, Cluster 1 (Codex review round 2): a structurally *valid* path
/// (`nodes.len() == edges.len() + 1`) whose referenced node/edge records do not exist in `db` must
/// still render successfully in JSON and NDJSON -- `WirePath` carries only ids and
/// `grax_wire::convert_value` never hydrates a path, so its records' absence is irrelevant to wire
/// conversion, exactly as it was before `presentation.rs` existed. This proves
/// `render_json_from_storage`/`render_ndjson_from_storage` route through the wire-only
/// `materialize_wire_rows` path, not the table-oriented `materialize_table` path, which would fail
/// here (compact table *text* for a path does hydrate, and would report `PathRenderError::
/// MissingNode`).
#[test]
fn structurally_valid_path_with_missing_records_still_renders_as_machine_output() {
    let database = temporary_database("valid-path-missing-records");
    let db = database.handle();

    // 2 nodes, 1 edge satisfies nodes.len() == edges.len() + 1, but none of these ids were ever
    // created in `db`.
    let path_snap = PathSnapshot {
        db: db.database_id(),
        nodes: vec![NodeId(1), NodeId(2)],
        edges: vec![EdgeId(1)],
    };

    let result = CollectedResultSet {
        columns: vec!["p".to_string()],
        rows: vec![vec![ResultCell::Path(path_snap.clone())]],
    };

    let json = render_json_from_storage(&result, db, &discard_tap()).expect(
        "a structurally valid path with missing records must still render successfully as JSON",
    );
    let decoded: WireResponse = from_json(&json).expect("decode failed");
    match decoded.body {
        WireResponseBody::Rows { rows, .. } => match &rows[0][0] {
            WireCell::Path(wire_path) => {
                assert_eq!(wire_path.nodes, path_snap.nodes);
                assert_eq!(wire_path.edges, path_snap.edges);
            }
            other => panic!("expected WireCell::Path, got {other:?}"),
        },
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    }

    render_ndjson_from_storage(&result, db, &discard_tap()).expect(
        "a structurally valid path with missing records must still render successfully as NDJSON",
    );

    drop(json);
    drop(result);
    drop(path_snap);
    database.close().unwrap();
}

// ================================================================================================
// Phase 6 Slice 7, sub-slice 7a, Story 4 (AC3): the structured-observation tap for JSON/NDJSON.
// ================================================================================================

/// A recording [`grax_cli::ObservationSink`] capturing every `observe_rows` call's own owned
/// snapshot -- columns and the **complete wire-row payload**, not merely a row count (round-1
/// review finding 2: a row-count-only recorder cannot catch a corrupted or substituted cell value
/// reaching the tap).
#[derive(Default)]
struct RecordingSink {
    observed: Vec<(Vec<String>, Vec<Vec<WireCell>>)>,
}

impl grax_cli::ObservationSink for RecordingSink {
    fn observe_table(&mut self, _presentation: &grax_cli::TablePresentation) {
        panic!("render_json_from_storage/render_ndjson_from_storage must never call observe_table");
    }
    fn observe_rows(&mut self, columns: &[String], rows: &[Vec<WireCell>]) {
        self.observed.push((columns.to_vec(), rows.to_vec()));
    }
}

/// An `ObservationSink` behind an `Arc<Mutex<..>>` so a test can inspect what it recorded *after*
/// the render call returns.
struct RecordingSinkHandle(std::sync::Arc<std::sync::Mutex<RecordingSink>>);
impl grax_cli::ObservationSink for RecordingSinkHandle {
    fn observe_table(&mut self, presentation: &grax_cli::TablePresentation) {
        self.0.lock().unwrap().observe_table(presentation);
    }
    fn observe_rows(&mut self, columns: &[String], rows: &[Vec<WireCell>]) {
        self.0.lock().unwrap().observe_rows(columns, rows);
    }
}

fn one_row_scalar_result() -> CollectedResultSet {
    CollectedResultSet {
        columns: vec!["x".to_string(), "y".to_string()],
        rows: vec![vec![
            ResultCell::Value(Value::Int(42)),
            ResultCell::Value(Value::Str("hello".to_string())),
        ]],
    }
}

/// The tap must observe the exact same columns/wire-rows the render then serializes, exactly once,
/// for both JSON and NDJSON.
///
/// **On ordering** (round-1 review finding 1): `render_json_from_storage`/
/// `render_ndjson_from_storage`'s own bodies are each
/// `materialize_wire_rows(...)?; tap.observe_rows(...); render_json/render_ndjson(...)`
/// (`crates/grax-cli/src/machine_render.rs`) -- a single synchronous function with no boundary this
/// test can independently observe *between* the `observe_rows` call and the subsequent render call
/// (neither `render_json` nor `render_ndjson` touches storage or any other externally visible
/// channel). This test and [`json_and_ndjson_materialization_failure_never_reaches_the_tap`]
/// together prove the *other* half of the required order empirically: materialization happens, and
/// only on success does the tap fire. The remaining half is proven by direct source inspection of
/// the three-line bodies above, and end to end through the remote path's real second production
/// boundary (`OutputSink`) by
/// `dispatch_line_observes_decoded_rows_before_writing_them_to_the_output_channel_in_every_format`
/// in `remote_backend.rs`, which asserts a shared ordered log records `["observe", "output"]`.
#[test]
fn json_and_ndjson_render_observe_rows_exactly_once_before_producing_text() {
    let database = temporary_database("observe-once");
    let db = database.handle();
    let result = one_row_scalar_result();
    let expected_rows = vec![vec![WireCell::Int(42), WireCell::Str("hello".to_string())]];

    let json_sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let json_tap = grax_cli::ObservationTap::new(RecordingSinkHandle(json_sink.clone()));
    let json = render_json_from_storage(&result, db, &json_tap).unwrap();
    {
        let observed = json_sink.lock().unwrap();
        assert_eq!(
            observed.observed.len(),
            1,
            "JSON tap must fire exactly once"
        );
        let (columns, rows) = &observed.observed[0];
        assert_eq!(columns, &vec!["x".to_string(), "y".to_string()]);
        assert_eq!(
            rows, &expected_rows,
            "the tap must observe the complete, correct wire-row payload"
        );
    }
    assert!(json.contains("\"x\""));

    let ndjson_sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let ndjson_tap = grax_cli::ObservationTap::new(RecordingSinkHandle(ndjson_sink.clone()));
    let ndjson = render_ndjson_from_storage(&result, db, &ndjson_tap).unwrap();
    {
        let observed = ndjson_sink.lock().unwrap();
        assert_eq!(
            observed.observed.len(),
            1,
            "NDJSON tap must fire exactly once"
        );
        let (columns, rows) = &observed.observed[0];
        assert_eq!(columns, &vec!["x".to_string(), "y".to_string()]);
        assert_eq!(
            rows, &expected_rows,
            "the tap must observe the complete, correct wire-row payload"
        );
    }
    assert!(ndjson.contains("\"x\""));

    drop(ndjson);
    drop(json);
    drop(result);
    database.close().unwrap();
}

/// The shipped binary's discard tap must produce byte-identical output to a real, recording tap.
#[test]
fn json_and_ndjson_output_is_byte_identical_regardless_of_which_tap_observes_it() {
    let database = temporary_database("byte-identical");
    let db = database.handle();
    let result = one_row_scalar_result();

    let via_discard_json = render_json_from_storage(&result, db, &discard_tap()).unwrap();
    let sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let tap = grax_cli::ObservationTap::new(RecordingSinkHandle(sink));
    let via_recording_json = render_json_from_storage(&result, db, &tap).unwrap();
    assert_eq!(via_discard_json, via_recording_json);

    let via_discard_ndjson = render_ndjson_from_storage(&result, db, &discard_tap()).unwrap();
    let sink2 = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let tap2 = grax_cli::ObservationTap::new(RecordingSinkHandle(sink2));
    let via_recording_ndjson = render_ndjson_from_storage(&result, db, &tap2).unwrap();
    assert_eq!(via_discard_ndjson, via_recording_ndjson);

    drop(via_recording_ndjson);
    drop(via_discard_ndjson);
    drop(via_recording_json);
    drop(via_discard_json);
    drop(result);
    database.close().unwrap();
}

/// A materialization failure (the catalog read-slot cap exhausted before rendering even reaches
/// text production) must reach the tap zero times, for both JSON and NDJSON independently (round-1
/// review finding 3: a JSON-only invocation would miss a regression that moved NDJSON's own
/// observation ahead of its materializer).
#[test]
fn json_and_ndjson_materialization_failure_never_reaches_the_tap() {
    let database = temporary_database_with_limits(
        "observe-failure-silence",
        WriteLimits {
            max_open_read_txns: 1,
            ..Default::default()
        },
    );
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let mut props = PropMap::new();
    props.insert(
        w.intern_propkey("name").unwrap(),
        Value::Str("Ada".to_string()),
    );
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();
    let ada_snap = db.node(ada).unwrap().unwrap();

    // Hold the single read slot open; build_resolver's catalog() will fail to acquire another.
    let _held = db.begin_read().unwrap();

    let result = CollectedResultSet {
        columns: vec!["n".to_string()],
        rows: vec![vec![ResultCell::Node(ada_snap)]],
    };

    let json_sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let json_tap = grax_cli::ObservationTap::new(RecordingSinkHandle(json_sink.clone()));
    let json_outcome = render_json_from_storage(&result, db, &json_tap);
    assert!(
        json_outcome.is_err(),
        "the exhausted catalog read-slot cap must fail JSON materialization"
    );
    assert!(
        json_sink.lock().unwrap().observed.is_empty(),
        "a JSON materialization failure must never reach the tap"
    );

    // The single read slot is still held (`_held` is still in scope): NDJSON must independently
    // fail the same way, and independently never reach its own tap.
    let ndjson_sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let ndjson_tap = grax_cli::ObservationTap::new(RecordingSinkHandle(ndjson_sink.clone()));
    let ndjson_outcome = render_ndjson_from_storage(&result, db, &ndjson_tap);
    assert!(
        ndjson_outcome.is_err(),
        "the exhausted catalog read-slot cap must fail NDJSON materialization"
    );
    assert!(
        ndjson_sink.lock().unwrap().observed.is_empty(),
        "an NDJSON materialization failure must never reach the tap"
    );

    drop(_held);
    drop(ndjson_outcome);
    drop(json_outcome);
    drop(result);
    database.close().unwrap();
}
