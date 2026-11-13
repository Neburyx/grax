//! External integration coverage for `render_table_from_storage` — proves A1 (aligned columns plus
//! an exact row-count/elapsed-time footer) and, in the capstone test, exercises the complete
//! sub-slice 1a stack (A2/A3/A4) end to end through the public table seam against real storage.

#![forbid(unsafe_code)]

use std::time::Duration;

use grax::{CollectedResultSet, LabelId, PathSnapshot, PropMap, ResultCell, Value};
use grax_cli::{
    render_table_from_storage, render_table_from_storage_timed, RenderError, RenderSource,
    TimingSelection,
};
use grax_storage::{Database, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::WireError;

#[path = "support/mod.rs"]
mod support;
use support::database as support_database;
use support::presentation as support_presentation;

/// A `RenderSource` wrapper that allows only a fixed number of `catalog()` acquisitions before
/// failing every subsequent one, delegating `node`/`edge` unconditionally. Used to prove
/// `render_table_from_storage` performs *exactly* as many catalog acquisitions as pre-`presentation
/// .rs` baseline did -- one per entity occurrence, shared between that occurrence's text and wire
/// representations, never two.
struct CatalogBudget<'a> {
    inner: &'a dyn RenderSource,
    remaining: std::cell::Cell<u32>,
}

impl<'a> CatalogBudget<'a> {
    fn new(inner: &'a dyn RenderSource, budget: u32) -> Self {
        Self {
            inner,
            remaining: std::cell::Cell::new(budget),
        }
    }
}

impl RenderSource for CatalogBudget<'_> {
    fn catalog(&self) -> Result<Box<dyn grax_storage::Catalog + '_>, RenderError> {
        let remaining = self.remaining.get();
        if remaining == 0 {
            return Err(RenderError::Storage(grax_storage::StorageError::Busy {
                reason: "test catalog budget exhausted".to_string(),
            }));
        }
        self.remaining.set(remaining - 1);
        self.inner.catalog()
    }
    fn node(&self, id: grax_core::NodeId) -> Result<Option<grax::NodeSnapshot>, RenderError> {
        self.inner.node(id)
    }
    fn edge(&self, id: grax_core::EdgeId) -> Result<Option<grax::EdgeSnapshot>, RenderError> {
        self.inner.edge(id)
    }
}

/// A fresh no-op observation tap for this file's tests, which prove table-rendering behavior, not
/// the observation tap itself (Phase 6 Slice 7, sub-slice 7a, Story 4).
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

#[test]
fn aligns_multicolumn_rows_by_char_count_and_appends_exact_footer() {
    let database = temporary_database("align");
    let db = database.handle();

    let result = CollectedResultSet {
        columns: vec!["header".to_string(), "n".to_string(), "data".to_string()],
        rows: vec![
            vec![
                ResultCell::Value(Value::Str("é".to_string())),
                ResultCell::Value(Value::Int(7)),
                ResultCell::Value(Value::Str("x".to_string())),
            ],
            vec![
                ResultCell::Value(Value::Str("世界".to_string())),
                ResultCell::Value(Value::Int(1000)),
                ResultCell::Value(Value::Str("longer".to_string())),
            ],
        ],
    };

    let rendered =
        render_table_from_storage(&result, Duration::from_micros(1_500), db, &discard_tap())
            .unwrap();
    assert_eq!(
        rendered,
        "header | n    | data\n\"é\"    | 7    | \"x\"\n\"世界\"   | 1000 | \"longer\"\n\nRows: 2 | Elapsed: 1.5ms"
    );

    drop(rendered);
    drop(result);
    database.close().unwrap();
}

#[test]
fn renders_zero_rows_with_header_only_widths() {
    let database = temporary_database("empty");
    let db = database.handle();

    let result = CollectedResultSet {
        columns: vec!["name".to_string(), "count".to_string()],
        rows: Vec::new(),
    };

    let rendered = render_table_from_storage(&result, Duration::ZERO, db, &discard_tap()).unwrap();
    assert_eq!(rendered, "name | count\n\nRows: 0 | Elapsed: 0ns");

    drop(rendered);
    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 1 (AC3, staging AC1's row half): `TimingSelection::Off`
/// omits the elapsed component of the footer entirely while keeping the exact row count.
#[test]
fn timing_off_omits_the_elapsed_suffix_but_keeps_the_row_count() {
    let database = temporary_database("timing-off");
    let db = database.handle();

    let result = CollectedResultSet {
        columns: vec!["name".to_string(), "count".to_string()],
        rows: vec![vec![
            ResultCell::Value(Value::Str("a".to_string())),
            ResultCell::Value(Value::Int(1)),
        ]],
    };

    let rendered = render_table_from_storage_timed(
        &result,
        Duration::from_micros(1_500),
        db,
        TimingSelection::Off,
        &discard_tap(),
    )
    .unwrap();
    assert_eq!(rendered, "name | count\n\"a\"  | 1\n\nRows: 1");
    assert!(
        !rendered.contains("Elapsed"),
        "timing off must omit the elapsed component entirely, got: {rendered:?}"
    );

    drop(rendered);
    drop(result);
    database.close().unwrap();
}

/// `TimingSelection::On` must produce output byte-identical to the existing default-on compatibility
/// wrapper, `render_table_from_storage` -- not merely a similar-looking footer.
#[test]
fn timing_on_matches_the_existing_default_on_footer_exactly() {
    let database = temporary_database("timing-on");
    let db = database.handle();

    let result = CollectedResultSet {
        columns: vec!["name".to_string(), "count".to_string()],
        rows: vec![vec![
            ResultCell::Value(Value::Str("a".to_string())),
            ResultCell::Value(Value::Int(1)),
        ]],
    };
    let elapsed = Duration::from_micros(1_500);

    let via_timed =
        render_table_from_storage_timed(&result, elapsed, db, TimingSelection::On, &discard_tap())
            .unwrap();
    let via_default = render_table_from_storage(&result, elapsed, db, &discard_tap()).unwrap();
    assert_eq!(via_timed, via_default);

    drop(via_default);
    drop(via_timed);
    drop(result);
    database.close().unwrap();
}

#[test]
fn renders_every_cell_family_end_to_end_in_one_real_table() {
    // Phase 6 Slice 8, sub-slice 8b, Story 2: this fixture's shape (the standard Ada--KNOWS(2020)
    // -->Bob graph plus the every-cell-family result-set assembly) is shared with the
    // `phase6_snap::render_table_result_cells` canonical witness via `tests/support/{database,
    // presentation}.rs`, so both consume one reviewed definition rather than drifting
    // independently.
    let temp = support_database::TempDb::create("capstone");
    let ids = support_database::seed_ada_knows_bob(&temp.db);
    let db = &temp.db;

    let ada_snapshot = db.node(ids.ada).unwrap().unwrap();
    let bob_snapshot = db.node(ids.bob).unwrap().unwrap();
    let edge_snapshot = db.edge(ids.ada_knows_bob).unwrap().unwrap();
    let path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![ids.ada, ids.bob],
        edges: vec![ids.ada_knows_bob],
    };

    let result = support_presentation::every_cell_family_result(
        ada_snapshot,
        edge_snapshot,
        bob_snapshot,
        path,
    );

    // Explicit per-column width tabulation (header length vs. this row's one rendered cell
    // length in that column), computed before transcribing the literal below rather than
    // eyeballed, per the plan's instruction for this larger asymmetric fixture:
    //
    // col 0 "value": header=5, cell "42"=2                                        -> width 5
    // col 1 "node":  header=4, cell "(:Person {name:\"Ada\"})"=22                  -> width 22
    // col 2 "edge":  header=4, cell "[:KNOWS {since:2020}]"=21                     -> width 21
    // col 3 "path":  header=4, cell "(:Person {name:\"Ada\"})-[:KNOWS {since:2020}]->(:Person {name:\"Bob\"})"=68 -> width 68
    // col 4 "list":  header=4, cell "[1, (:Person {name:\"Bob\"})]"=27             -> width 27
    // col 5 "map":   header=3, cell "{\"n\": (:Person {name:\"Bob\"})}"=29          -> width 29 (last column, unpadded)

    let rendered = render_table_from_storage(
        &result,
        Duration::from_micros(1_500),
        db,
        &support_presentation::discard_tap(),
    )
    .unwrap();
    assert_eq!(
        rendered,
        "value | node                   | edge                  | path                                                                 | list                        | map\n\
         42    | (:Person {name:\"Ada\"}) | [:KNOWS {since:2020}] | (:Person {name:\"Ada\"})-[:KNOWS {since:2020}]->(:Person {name:\"Bob\"}) | [1, (:Person {name:\"Bob\"})] | {\"n\": (:Person {name:\"Bob\"})}\n\n\
         Rows: 1 | Elapsed: 1.5ms"
    );
}

#[test]
fn cell_error_fails_the_whole_table_without_replacement() {
    let database = temporary_database("cell-error");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mut props = PropMap::new();
    props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();

    let good_snapshot = db.node(ada).unwrap().unwrap();
    let mut bad_snapshot = good_snapshot.clone();
    bad_snapshot.labels.push(LabelId(999_999));

    let result = CollectedResultSet {
        columns: vec!["good".to_string(), "bad".to_string()],
        rows: vec![vec![
            ResultCell::Node(good_snapshot),
            ResultCell::Node(bad_snapshot),
        ]],
    };

    match render_table_from_storage(&result, Duration::ZERO, db, &discard_tap()).unwrap_err() {
        RenderError::UnresolvedName(WireError::UnresolvedName { kind, id }) => {
            assert_eq!(kind, "label");
            assert_eq!(id, 999_999);
        }
        other => panic!("expected an unresolved-label error, got {other:?}"),
    }

    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5a, Cluster 1 (Codex review round 3): `render_table_from_storage`
/// must not acquire a catalog for a result with no entity cells at all -- exactly its pre-existing,
/// pre-`presentation.rs` contract (only `render_result_cell_from_storage`'s own per-entity catalog
/// fetch ever touched storage; a `Value` cell's `render_value` takes no storage parameter). Holding
/// the database's one available read slot open proves this: if table materialization performed any
/// whole-result catalog pre-scan, this would fail with `StorageError::Busy`; it must instead
/// succeed, exactly as it did before this cluster existed.
#[test]
fn scalar_only_table_needs_no_catalog_even_under_exhausted_admission() {
    let database = temporary_database_with_limits(
        "scalar-only-busy",
        WriteLimits {
            max_open_read_txns: 1,
            ..Default::default()
        },
    );
    let db = database.handle();

    // Hold the single read slot open; a whole-result resolver pre-scan's own `catalog()` call
    // would fail to acquire another.
    let held = db.begin_read().unwrap();

    let result = CollectedResultSet {
        columns: vec!["n".to_string(), "s".to_string()],
        rows: vec![vec![
            ResultCell::Value(Value::Int(1)),
            ResultCell::Value(Value::Str("scalar".to_string())),
        ]],
    };

    let rendered = render_table_from_storage(&result, Duration::ZERO, db, &discard_tap())
        .expect("a scalar-only result must render without any catalog access");
    assert_eq!(rendered, "n | s\n1 | \"scalar\"\n\nRows: 1 | Elapsed: 0ns");

    drop(held);
    drop(rendered);
    drop(result);
    database.close().unwrap();
}

/// Same proof, negative form: an *empty* result (no rows at all) must also render without any
/// catalog access.
#[test]
fn empty_table_needs_no_catalog_even_under_exhausted_admission() {
    let database = temporary_database_with_limits(
        "empty-busy",
        WriteLimits {
            max_open_read_txns: 1,
            ..Default::default()
        },
    );
    let db = database.handle();

    let held = db.begin_read().unwrap();

    let result = CollectedResultSet {
        columns: vec!["name".to_string()],
        rows: Vec::new(),
    };

    let rendered = render_table_from_storage(&result, Duration::ZERO, db, &discard_tap())
        .expect("an empty result must render without any catalog access");
    assert_eq!(rendered, "name\n\nRows: 0 | Elapsed: 0ns");

    drop(held);
    drop(rendered);
    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5a, Cluster 1 (Codex review round 3): a whole-result batch resolver
/// pre-scan would let a *later* row's unresolvable name preempt an *earlier* row's own,
/// differently-shaped failure. Table rendering's pre-existing, row-major error priority must
/// survive: row 0's structurally invalid path fails first, exactly as
/// `render_result_cell_from_storage`'s own per-cell traversal order always guaranteed, never
/// reordered by anything resolved later in the result.
#[test]
fn earlier_invalid_path_preempts_a_later_rows_unresolved_name() {
    let database = temporary_database("earlier-wins");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mut props = PropMap::new();
    props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();

    // Row 0: a structurally invalid path (1 node, 1 edge violates nodes.len() == edges.len() + 1).
    let bad_path = PathSnapshot {
        db: db.database_id(),
        nodes: vec![grax::NodeId(1)],
        edges: vec![grax::EdgeId(1)],
    };

    // Row 1: a node with an unresolvable label, which a whole-result pre-scan would have caught
    // first (since it would resolve every row's names before rendering any row's text).
    let good_snapshot = db.node(ada).unwrap().unwrap();
    let mut bad_snapshot = good_snapshot.clone();
    bad_snapshot.labels.push(LabelId(999_999));

    let result = CollectedResultSet {
        columns: vec!["cell".to_string()],
        rows: vec![
            vec![ResultCell::Path(bad_path)],
            vec![ResultCell::Node(bad_snapshot)],
        ],
    };

    match render_table_from_storage(&result, Duration::ZERO, db, &discard_tap()).unwrap_err() {
        RenderError::InvalidPath(grax_cli::PathRenderError::LengthMismatch { nodes, edges }) => {
            assert_eq!(nodes, 1);
            assert_eq!(edges, 1);
        }
        other => panic!(
            "expected row 0's own RenderError::InvalidPath(LengthMismatch) to win, got {other:?}"
        ),
    }

    drop(result);
    database.close().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5a, Cluster 1 (Codex review round 4): a one-node table must perform
/// exactly the *same number* of catalog acquisitions `render_table_from_storage` always required at
/// commit `d06afde` -- one, shared between the node's text and its wire value -- not two (one per
/// representation, computed independently). A budget of exactly one successful `catalog()` call,
/// enforced by `CatalogBudget`, still lets the render succeed; a second, independent acquisition for
/// the same node would exhaust the budget and fail where baseline (and this fixed code) does not.
#[test]
fn one_node_table_needs_exactly_one_catalog_acquisition_not_two() {
    let database = temporary_database("one-catalog-acquisition");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mut props = PropMap::new();
    props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();

    let snapshot = db.node(ada).unwrap().unwrap();
    let result = CollectedResultSet {
        columns: vec!["n".to_string()],
        rows: vec![vec![ResultCell::Node(snapshot)]],
    };

    let rendered = {
        let budget = CatalogBudget::new(db, 1);
        render_table_from_storage(&result, Duration::ZERO, &budget, &discard_tap()).expect(
            "a one-node table must succeed with exactly one catalog acquisition, matching the \
         pre-existing baseline; two independent acquisitions (one per representation) would \
         exhaust this budget and fail",
        )
    };
    assert_eq!(
        rendered,
        "n\n(:Person {name:\"Ada\"})\n\nRows: 1 | Elapsed: 0ns"
    );

    drop(rendered);
    drop(result);
    database.close().unwrap();
}

// ================================================================================================
// Phase 6 Slice 7, sub-slice 7a, Story 4 (AC3): the structured-observation tap for table rendering.
// ================================================================================================

/// A recording [`grax_cli::ObservationSink`] capturing every `observe_table` call's own owned
/// snapshot -- columns, elapsed, and the **actual rendered cell text of every row**, not merely a
/// row count (round-1 review finding 2: a row-count-only recorder cannot catch a corrupted or
/// substituted cell value reaching the tap) -- both proving the tap actually fires and letting a
/// test assert "exactly once" with the correct payload.
#[derive(Default)]
struct RecordingSink {
    observed: Vec<(Vec<String>, Vec<Vec<String>>, Duration)>,
}

impl grax_cli::ObservationSink for RecordingSink {
    fn observe_table(&mut self, presentation: &grax_cli::TablePresentation) {
        let row_texts: Vec<Vec<String>> = presentation
            .rows
            .iter()
            .map(|row| row.iter().map(|cell| cell.text.clone()).collect())
            .collect();
        self.observed.push((
            presentation.columns.clone(),
            row_texts,
            presentation.elapsed,
        ));
    }
    fn observe_rows(&mut self, _columns: &[String], _rows: &[Vec<grax_wire::WireCell>]) {
        panic!("render_table_from_storage must never call observe_rows");
    }
}

fn one_row_result() -> CollectedResultSet {
    CollectedResultSet {
        columns: vec!["name".to_string(), "count".to_string()],
        rows: vec![vec![
            ResultCell::Value(Value::Str("a".to_string())),
            ResultCell::Value(Value::Int(1)),
        ]],
    }
}

/// The tap must observe the exact same row payload the render then turns into text, and must fire
/// exactly once for one successful tabular result.
///
/// **On ordering** (round-1 review finding 1): `render_table_from_storage_timed`'s own body is
/// `materialize_table(...)?; tap.observe_table(&presentation); render_table_timed(&presentation,
/// timing)` (`crates/grax-cli/src/table.rs`) -- a single synchronous function with no boundary this
/// test can independently observe *between* the `observe_table` call and the subsequent
/// `render_table_timed` call (`render_table_timed` never touches storage or any other externally
/// visible channel; it is a pure function over the already-owned `presentation`). This test and
/// [`table_render_materialization_failure_never_reaches_the_tap`] together prove the *other*
/// half of the required order empirically: materialization happens, and only on success does the
/// tap fire (never before, never on failure). The remaining half -- that the tap fires *before* the
/// render, not after -- is proven by direct source inspection of the three-line body above, and,
/// end to end through a real second production boundary (the shell's `OutputSink`), by
/// `execute_command_observes_the_table_presentation_exactly_once_through_the_public_boundary` in
/// `tests/application_entry.rs`, which asserts a shared ordered log records `["observe", "output"]`.
#[test]
fn table_render_observes_the_presentation_exactly_once_before_producing_text() {
    let database = temporary_database("observe-once");
    let db = database.handle();
    let result = one_row_result();

    let sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let tap = grax_cli::ObservationTap::new(RecordingSinkHandle(sink.clone()));

    let rendered =
        render_table_from_storage(&result, Duration::from_micros(1_500), db, &tap).unwrap();

    let observed = sink.lock().unwrap();
    assert_eq!(
        observed.observed.len(),
        1,
        "the tap must fire exactly once for one successful tabular render"
    );
    let (columns, row_texts, elapsed) = &observed.observed[0];
    assert_eq!(columns, &vec!["name".to_string(), "count".to_string()]);
    assert_eq!(
        row_texts,
        &vec![vec!["\"a\"".to_string(), "1".to_string()]],
        "the tap must observe the actual rendered cell text of every row, not just a row count"
    );
    assert_eq!(*elapsed, Duration::from_micros(1_500));
    // The observed data precedes rendering, but rendering itself is unaffected by the tap's
    // existence: this is exactly the same text a discard tap produces (see the byte-equality test
    // below), proven here by construction (the render call above has already returned it).
    assert!(rendered.contains("name | count"));

    drop(observed);
    drop(rendered);
    drop(result);
    database.close().unwrap();
}

/// An `ObservationSink` behind an `Arc<Mutex<..>>` so a test can inspect what it recorded *after*
/// the render call returns, without `ObservationTap` itself (which already wraps its own internal
/// `Arc<Mutex<..>>`) needing to expose that internal state.
struct RecordingSinkHandle(std::sync::Arc<std::sync::Mutex<RecordingSink>>);
impl grax_cli::ObservationSink for RecordingSinkHandle {
    fn observe_table(&mut self, presentation: &grax_cli::TablePresentation) {
        self.0.lock().unwrap().observe_table(presentation);
    }
    fn observe_rows(&mut self, columns: &[String], rows: &[Vec<grax_wire::WireCell>]) {
        self.0.lock().unwrap().observe_rows(columns, rows);
    }
}

/// The shipped binary's discard tap must produce byte-identical output to a real, recording tap --
/// the tap's presence or absence must never change what is rendered.
#[test]
fn table_render_output_is_byte_identical_regardless_of_which_tap_observes_it() {
    let database = temporary_database("byte-identical");
    let db = database.handle();
    let result = one_row_result();

    let via_discard =
        render_table_from_storage(&result, Duration::from_micros(1_500), db, &discard_tap())
            .unwrap();
    let sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let tap = grax_cli::ObservationTap::new(RecordingSinkHandle(sink));
    let via_recording =
        render_table_from_storage(&result, Duration::from_micros(1_500), db, &tap).unwrap();

    assert_eq!(via_discard, via_recording);

    drop(via_recording);
    drop(via_discard);
    drop(result);
    database.close().unwrap();
}

/// A materialization failure (the catalog budget exhausted before the render even reaches text
/// production) must reach the tap zero times -- observation only ever follows a successful
/// materialization, never a failed one.
#[test]
fn table_render_materialization_failure_never_reaches_the_tap() {
    let database = temporary_database("observe-failure-silence");
    let db = database.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mut props = PropMap::new();
    props.insert(name, Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();

    let snapshot = db.node(ada).unwrap().unwrap();
    let result = CollectedResultSet {
        columns: vec!["n".to_string()],
        rows: vec![vec![ResultCell::Node(snapshot)]],
    };

    // Budget of 0: the very first catalog acquisition (inside materialize_table) fails, so
    // rendering never reaches the tap at all.
    let sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
    let tap = grax_cli::ObservationTap::new(RecordingSinkHandle(sink.clone()));
    let outcome = {
        let budget = CatalogBudget::new(db, 0);
        render_table_from_storage(&result, Duration::ZERO, &budget, &tap)
    };

    assert!(
        outcome.is_err(),
        "the exhausted catalog budget must fail materialization"
    );
    assert!(
        sink.lock().unwrap().observed.is_empty(),
        "a materialization failure must never reach the tap"
    );
    drop(outcome);
    drop(result);
    database.close().unwrap();
}
