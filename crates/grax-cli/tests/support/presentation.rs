//! Shared presentation-side helpers for Phase 6 CLI integration tests.
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 2. Pre-`support/mod.rs` (Story 7 adds the facade); each
//! consumer path-includes this file directly. Because every `tests/*.rs` file compiles as its own
//! separate crate, each consumer gets its own private compilation of this module and only some
//! consumers need every helper -- `dead_code` is allowed at the module level for exactly that
//! reason, not because any helper here is actually unreferenced across the crate's test suite.
#![forbid(unsafe_code)]
#![allow(dead_code)]

use std::collections::BTreeMap;

use grax::{CollectedResultSet, EdgeSnapshot, NodeSnapshot, PathSnapshot, ResultCell, Value};

/// A fresh no-op observation tap, for tests that prove rendering behavior, not the tap itself.
pub fn discard_tap() -> grax_cli::ObservationTap {
    grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
}

/// The canonical every-cell-family result set: one row exercising `Value`, `Node`, `Edge`, `Path`,
/// `List` (containing an entity), and `Map` (containing an entity) -- reused by the table detailed
/// regression and every `phase6_snap` family so this fixture's shape is reviewed once, not
/// independently drifted per target.
pub fn every_cell_family_result(
    node: NodeSnapshot,
    edge: EdgeSnapshot,
    list_and_map_entity: NodeSnapshot,
    path: PathSnapshot,
) -> CollectedResultSet {
    let list_with_entity = vec![
        ResultCell::Value(Value::Int(1)),
        ResultCell::Node(list_and_map_entity.clone()),
    ];
    let mut map_with_entity = BTreeMap::new();
    map_with_entity.insert("n".to_string(), ResultCell::Node(list_and_map_entity));

    CollectedResultSet {
        columns: vec![
            "value".to_string(),
            "node".to_string(),
            "edge".to_string(),
            "path".to_string(),
            "list".to_string(),
            "map".to_string(),
        ],
        rows: vec![vec![
            ResultCell::Value(Value::Int(42)),
            ResultCell::Node(node),
            ResultCell::Edge(edge),
            ResultCell::Path(path),
            ResultCell::List(list_with_entity),
            ResultCell::Map(map_with_entity),
        ]],
    }
}

/// Replace `real_db_id` with a fixed placeholder on every [`grax_wire::WireCell::Node`]/`Edge`/
/// `Path` in `rendered`'s decoded JSON response, then re-render through the same public
/// [`grax_cli::render_json`] the original text came from, so a JSON snapshot pins logical structure
/// without also pinning one run's random `DatabaseId` (`grax_storage` assigns a fresh random
/// lineage UUID to every created database).
///
/// Decodes into the real typed wire DTOs rather than walking untyped JSON: a
/// [`grax_wire::WireCell::Map`] (an ordinary result cell -- e.g. this fixture's own `map` column)
/// can legitimately carry a user key literally named `"db"` alongside other keys the JSON shape
/// alone cannot be told apart from an entity envelope's reserved fields, since map keys are
/// arbitrary property/column names. A `WireCell::Node`/`Edge`/`Path`'s own `db` field is only ever
/// present on that specific enum variant, decoded via the crate's own `$grax`-tagged
/// discriminator -- there is no shape a `Map` cell's *contents* could take that would decode into
/// one of those variants instead, so this rewrite can never touch anything but the entity's own
/// lineage field.
pub fn redact_json_database_id(rendered: &str, real_db_id: grax::DatabaseId) -> String {
    let decoded: grax_wire::WireResponse =
        grax_wire::from_json(rendered).expect("rendered JSON must decode as WireResponse");
    let (columns, mut rows) = match decoded.body {
        grax_wire::WireResponseBody::Rows { columns, rows, .. } => (columns, rows),
        other => panic!("expected WireResponseBody::Rows for a read result, got {other:?}"),
    };
    for row in rows.iter_mut() {
        for cell in row.iter_mut() {
            redact_wire_cell(cell, real_db_id);
        }
    }
    grax_cli::render_json(&columns, &rows).expect("re-rendering redacted rows must succeed")
}

/// The NDJSON counterpart of [`redact_json_database_id`]: decodes every framing line into its real
/// typed [`grax_wire::WireNdjsonRecord`], redacts each row's cells the same way, and re-renders
/// through the same public [`grax_cli::render_ndjson`] the original text came from.
pub fn redact_ndjson_database_id(rendered: &str, real_db_id: grax::DatabaseId) -> String {
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    for line in rendered.lines() {
        if line.is_empty() {
            continue;
        }
        let record: grax_wire::WireNdjsonRecord =
            grax_wire::from_json(line).expect("each NDJSON line must decode as WireNdjsonRecord");
        match record {
            grax_wire::WireNdjsonRecord::Header(header) => columns = header.columns,
            grax_wire::WireNdjsonRecord::Row(mut row) => {
                for cell in row.values.iter_mut() {
                    redact_wire_cell(cell, real_db_id);
                }
                rows.push(row.values);
            }
            grax_wire::WireNdjsonRecord::Terminal(_) => {}
        }
    }
    grax_cli::render_ndjson(&columns, &rows).expect("re-rendering redacted rows must succeed")
}

/// Recursively rewrite `real_db_id` to a fixed placeholder on every `Node`/`Edge`/`Path` reachable
/// through `cell`, including ones nested inside `List`/`Map` containers.
fn redact_wire_cell(cell: &mut grax_wire::WireCell, real_db_id: grax::DatabaseId) {
    let placeholder = grax::DatabaseId(0);
    match cell {
        grax_wire::WireCell::Node(node) => {
            if node.db == real_db_id {
                node.db = placeholder;
            }
        }
        grax_wire::WireCell::Edge(edge) => {
            if edge.db == real_db_id {
                edge.db = placeholder;
            }
        }
        grax_wire::WireCell::Path(path) => {
            if path.db == real_db_id {
                path.db = placeholder;
            }
        }
        grax_wire::WireCell::List(items) => {
            for item in items.iter_mut() {
                redact_wire_cell(item, real_db_id);
            }
        }
        grax_wire::WireCell::Map(map) => {
            for value in map.values_mut() {
                redact_wire_cell(value, real_db_id);
            }
        }
        _ => {}
    }
}
