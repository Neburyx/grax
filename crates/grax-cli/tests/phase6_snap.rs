//! Phase 6 Slice 8, sub-slice 8b: canonical `ResultCell` presentation golden snapshots
//! (`insta`), proving AC8b-3 -- that table, JSON, and NDJSON rendering of the approved
//! `ResultCell` meanings, through the landed presentation paths, agree on the same logical
//! content. These compatibility witnesses drive the same public `grax-cli` rendering seam as the
//! detailed regressions in `table_rendering.rs`/`machine_rendering.rs`; they do not reimplement
//! rendering or weaken those tests' own assertions.

#![forbid(unsafe_code)]

use std::time::Duration;

#[path = "support/mod.rs"]
mod support;
use support::{database, loopback, presentation, process};

use database::TempDb;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use presentation::{
    discard_tap, every_cell_family_result, redact_json_database_id, redact_ndjson_database_id,
};

mod phase6_snap {
    use super::*;

    /// AC8b-3 (table): every cell family -- `Value`, `Node`, `Edge`, `Path`, entity-bearing
    /// `List`, entity-bearing `Map` -- through `render_table_from_storage`. Table text never
    /// carries the entity's `DatabaseId`, so no redaction is needed here; `elapsed` is a
    /// caller-supplied fixed `Duration`, not a wall-clock measurement, so it is already
    /// deterministic without normalization.
    #[test]
    fn render_table_result_cells() {
        let temp = TempDb::create("phase6-snap-table");
        let ids = database::seed_ada_knows_bob(&temp.db);

        let ada = temp.db.node(ids.ada).unwrap().unwrap();
        let bob = temp.db.node(ids.bob).unwrap().unwrap();
        let edge = temp.db.edge(ids.ada_knows_bob).unwrap().unwrap();
        let path = grax::PathSnapshot {
            db: temp.db.database_id(),
            nodes: vec![ids.ada, ids.bob],
            edges: vec![ids.ada_knows_bob],
        };

        let result = every_cell_family_result(ada, edge, bob, path);

        let rendered = grax_cli::render_table_from_storage(
            &result,
            Duration::from_micros(1_500),
            &temp.db,
            &discard_tap(),
        )
        .unwrap();

        insta::assert_snapshot!(rendered);
    }

    /// AC8b-3 (JSON): the same every-cell-family result through
    /// `render_json_from_storage`. The rendered JSON embeds every entity's `DatabaseId` (a fresh
    /// random UUID per temp database), so it is redacted to a fixed placeholder before
    /// snapshotting -- the only normalization this witness needs, matching the division's
    /// "normalize elapsed time and temporary paths" allowance for whatever is actually
    /// nondeterministic in a given rendering path.
    #[test]
    fn render_json_result_cells() {
        let temp = TempDb::create("phase6-snap-json");
        let ids = database::seed_ada_knows_bob(&temp.db);

        let ada = temp.db.node(ids.ada).unwrap().unwrap();
        let bob = temp.db.node(ids.bob).unwrap().unwrap();
        let edge = temp.db.edge(ids.ada_knows_bob).unwrap().unwrap();
        let path = grax::PathSnapshot {
            db: temp.db.database_id(),
            nodes: vec![ids.ada, ids.bob],
            edges: vec![ids.ada_knows_bob],
        };

        let result = every_cell_family_result(ada, edge, bob, path);

        let rendered =
            grax_cli::render_json_from_storage(&result, &temp.db, &discard_tap()).unwrap();
        let redacted = redact_json_database_id(&rendered, temp.db.database_id());

        insta::assert_snapshot!(redacted);
    }

    /// AC8b-3 (NDJSON): the same every-cell-family result through
    /// `render_ndjson_from_storage`, redacted the same way as the JSON witness above.
    #[test]
    fn render_ndjson_result_cells() {
        let temp = TempDb::create("phase6-snap-ndjson");
        let ids = database::seed_ada_knows_bob(&temp.db);

        let ada = temp.db.node(ids.ada).unwrap().unwrap();
        let bob = temp.db.node(ids.bob).unwrap().unwrap();
        let edge = temp.db.edge(ids.ada_knows_bob).unwrap().unwrap();
        let path = grax::PathSnapshot {
            db: temp.db.database_id(),
            nodes: vec![ids.ada, ids.bob],
            edges: vec![ids.ada_knows_bob],
        };

        let result = every_cell_family_result(ada, edge, bob, path);

        let rendered =
            grax_cli::render_ndjson_from_storage(&result, &temp.db, &discard_tap()).unwrap();
        let redacted = redact_ndjson_database_id(&rendered, temp.db.database_id());

        insta::assert_snapshot!(redacted);
    }

    /// AC8b-5 (embedded plan-tree half): a real embedded `EXPLAIN` plan tree, deterministic
    /// because `EXPLAIN` never executes -- no elapsed/profile component exists to normalize.
    #[test]
    fn plan_tree_embedded_explain() {
        // Not `TempDb` here: its backing file must survive across the subprocess call below, and
        // `TempDb` removes its file on drop.
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("phase6-snap-plan-tree-embedded-explain").unwrap(),
        );
        let path = authority.path().unwrap();
        let db =
            OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
                .unwrap();
        database::seed_ada_knows_bob(db.handle());
        drop(db);

        let output = process::run_grax_with_stdin(
            &["open", path.to_str().unwrap()],
            b":timing off\nEXPLAIN MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
        );
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

        authority.checked_cleanup().unwrap();

        insta::assert_snapshot!(stdout);
    }

    /// AC8b-5 (remote plan-tree half): the same plan-only shape, driven remotely through a
    /// scripted `WireResponseBody::Plan` response instead of a real embedded plan -- deterministic
    /// because the fixture, not real execution, defines the plan's contents.
    #[test]
    fn plan_tree_remote_explain() {
        let plan = explain_only_plan();
        let script = vec![(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Plan { plan: plan.clone() },
            })
            .expect("encode explain plan response"),
        )];
        let (url, rx, accepted, handle) = loopback::start_scripted_loopback_server(script);
        let output = process::run_grax_with_stdin(
            &["connect", &url],
            b":timing off\n:explain MATCH (n) RETURN n;\n:quit\n",
        );
        loopback::drain_requests(rx, handle, 1);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "expected exactly one accepted connection"
        );
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

        insta::assert_snapshot!(stdout);
    }

    /// AC8b-5 (profiled rows/work/coarse-time meaning): a scripted profiled
    /// `WireResponseBody::Plan` response, proving the profiled tree's rows/work/coarse-time
    /// framing renders through the real `render_plan_table` seam -- driven remotely (rather than a
    /// real embedded `PROFILE`) specifically because a real profile's coarse elapsed time is not
    /// deterministic across runs and would defeat a pinned golden snapshot.
    #[test]
    fn plan_tree_profiled() {
        let plan = grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "AllNodesScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: Some(grax_wire::WirePlanProfile {
                    rows: 1,
                    work: 1,
                    time_coarse: "1".to_string(),
                }),
            }],
        };
        let script = vec![(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Plan { plan: plan.clone() },
            })
            .expect("encode profile plan response"),
        )];
        let (url, rx, accepted, handle) = loopback::start_scripted_loopback_server(script);
        let output = process::run_grax_with_stdin(
            &["connect", &url],
            b":timing off\n:profile MATCH (n) RETURN n;\n:quit\n",
        );
        loopback::drain_requests(rx, handle, 1);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "expected exactly one accepted connection"
        );
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
        for marker in ["rows=", "work=", "time="] {
            assert!(
                stdout.contains(marker),
                "expected the profiled plan tree to carry operator metrics, got: {stdout:?}"
            );
        }

        insta::assert_snapshot!(stdout);
    }

    fn explain_only_plan() -> grax_wire::WirePlanDocument {
        grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "AllNodesScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: None,
            }],
        }
    }
}

// Not part of the `phase6_snap::` canonical namespace: these prove the *shared support helper's*
// own correctness (the redaction functions used above), not a derived acceptance row.

/// Codex review round 3 finding: a `WireCell::Map` cell is ordinary result data whose keys are
/// arbitrary property/column names -- it can legitimately be named `"db"` and even sit next to
/// keys named `"id"`, `"type"`, or `"nodes"` (the entity envelope's own reserved field names,
/// coincidentally reused as map keys), without becoming an entity envelope. The real `db` field
/// only exists on the `Node`/`Edge`/`Path` enum variants, decoded via `grax_wire`'s own
/// `$grax`-tagged discriminator, never on `Map`. This proves such a map survives redaction
/// unchanged while a real entity elsewhere in the same result still gets redacted.
#[test]
fn redact_json_database_id_does_not_touch_a_map_property_shaped_like_an_envelope() {
    let temp = TempDb::create("phase6-redact-collision-json");
    let ids = database::seed_ada_knows_bob(&temp.db);
    let ada = temp.db.node(ids.ada).unwrap().unwrap();

    let real_id = temp.db.database_id();
    let colliding_hex = format!("{:032x}", real_id.0);

    let mut colliding_map = std::collections::BTreeMap::new();
    colliding_map.insert(
        "db".to_string(),
        grax::ResultCell::Value(grax::Value::Str(colliding_hex.clone())),
    );
    colliding_map.insert(
        "id".to_string(),
        grax::ResultCell::Value(grax::Value::Str("not-an-entity".to_string())),
    );
    colliding_map.insert(
        "type".to_string(),
        grax::ResultCell::Value(grax::Value::Str("not-an-entity".to_string())),
    );
    colliding_map.insert(
        "nodes".to_string(),
        grax::ResultCell::Value(grax::Value::Str("not-an-entity".to_string())),
    );

    let result = grax::CollectedResultSet {
        columns: vec!["real_node".to_string(), "colliding_map".to_string()],
        rows: vec![vec![
            grax::ResultCell::Node(ada),
            grax::ResultCell::Map(colliding_map),
        ]],
    };

    let rendered = grax_cli::render_json_from_storage(&result, &temp.db, &discard_tap()).unwrap();
    assert!(
        rendered.contains(&colliding_hex),
        "the real DatabaseId must actually appear in the unredacted rendering, or this test proves \
         nothing: {rendered}"
    );

    let redacted = redact_json_database_id(&rendered, real_id);

    // The colliding map's own "db" value survives byte-for-byte.
    assert!(
        redacted.contains(&format!("\"db\":\"{colliding_hex}\"")),
        "the colliding map's own \"db\" property must NOT be redacted: {redacted}"
    );
    // The real node's entity envelope field IS redacted, leaving only the colliding map's own
    // untouched copy as the sole remaining occurrence of the real hex text.
    assert_eq!(
        redacted.matches(&colliding_hex).count(),
        1,
        "expected exactly one surviving occurrence (the colliding map's own untouched copy); the \
         real entity's db field must have been redacted away: {redacted}"
    );
    assert!(
        redacted.contains("\"00000000000000000000000000000000\""),
        "the real node's db field must be rewritten to the fixed placeholder: {redacted}"
    );
}

/// The NDJSON counterpart of the collision proof above.
#[test]
fn redact_ndjson_database_id_does_not_touch_a_map_property_shaped_like_an_envelope() {
    let temp = TempDb::create("phase6-redact-collision-ndjson");
    let ids = database::seed_ada_knows_bob(&temp.db);
    let ada = temp.db.node(ids.ada).unwrap().unwrap();

    let real_id = temp.db.database_id();
    let colliding_hex = format!("{:032x}", real_id.0);

    let mut colliding_map = std::collections::BTreeMap::new();
    colliding_map.insert(
        "db".to_string(),
        grax::ResultCell::Value(grax::Value::Str(colliding_hex.clone())),
    );
    colliding_map.insert(
        "id".to_string(),
        grax::ResultCell::Value(grax::Value::Str("not-an-entity".to_string())),
    );

    let result = grax::CollectedResultSet {
        columns: vec!["real_node".to_string(), "colliding_map".to_string()],
        rows: vec![vec![
            grax::ResultCell::Node(ada),
            grax::ResultCell::Map(colliding_map),
        ]],
    };

    let rendered = grax_cli::render_ndjson_from_storage(&result, &temp.db, &discard_tap()).unwrap();
    assert!(
        rendered.contains(&colliding_hex),
        "the real DatabaseId must actually appear in the unredacted rendering, or this test proves \
         nothing: {rendered}"
    );

    let redacted = redact_ndjson_database_id(&rendered, real_id);

    assert!(
        redacted.contains(&format!("\"db\":\"{colliding_hex}\"")),
        "the colliding map's own \"db\" property must NOT be redacted: {redacted}"
    );
    assert!(
        redacted.contains("\"00000000000000000000000000000000\""),
        "the real node's db field must be rewritten to the fixed placeholder: {redacted}"
    );
}
