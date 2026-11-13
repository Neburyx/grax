//! Phase 6 Slice 6a, Pass P6, Story 9b `[proof-only]`: the externally-reachable half of the
//! `grax-cli` embedded legacy-compatibility closeout. **Story 9b completes AC8** (its sole
//! completing owner, per the division's coverage audit), building on Story 9a's public-facade
//! fixture.
//!
//! Story 9b's assertions are split across two locations by a structural constraint of this crate's
//! own landed encapsulation, not by preference: `spawn_execution_worker` is `pub(super)` and
//! `EmbeddedBackend` is `pub(crate)`, so the idle worker and the active backend are **unreachable
//! from an external integration test**. Those live in `embedded_backend.rs`'s own `#[cfg(test)]
//! mod tests`, alongside where Passes P3 and P4 put theirs. This file covers what *is* externally
//! reachable: the **presentation** dimension, against the crate's public library surface.
//!
//! What it proves that no existing test does:
//!
//! 1. **Signatures** — every non-plan renderer still has byte-exact parameter and return types,
//!    proven at compile time by `fn`-pointer coercion. Pass P2 added three functions to
//!    `presentation.rs` and re-ordered `lib.rs`'s `pub use` list; a signature drift in a neighbour
//!    would otherwise only surface at some future call site.
//! 2. **Family separation** — each renderer family still produces its own shape, and each
//!    `_ndjson` still delegates to *its own* `_json` sibling rather than another family's. Three
//!    near-identically-shaped `render_*_ndjson` one-liners now sit adjacent in `presentation.rs`
//!    after Pass P2. What is genuinely new here is narrower than an earlier draft of this comment
//!    claimed (round-1 review finding 7 corrected it): the existing single-family tests *do* each
//!    compare their own `_ndjson` against their own `_json`, and the three functions' parameter
//!    types differ enough that a literal copy-paste would usually fail to compile. The additions are
//!    the **pairwise-distinctness** and **cross-family** assertions no single-family test makes, plus
//!    the *tabular* family's deliberate non-delegation, which nothing pinned at all.
//! 3. **Timing independence** (Phase 6 Slice 6, sub-slice 6c, Story 1, AC3) — the DDL, `Committed`,
//!    and JSON/NDJSON renderer families take exactly their pre-6c signatures, with no
//!    `TimingSelection`/`PresentationOptions` parameter added to any of them; the two new
//!    timing-aware table entry points (`render_table_timed`/`render_table_from_storage_timed`) and
//!    their default-on compatibility wrappers are pinned to their own planned signatures too.

#![forbid(unsafe_code)]

use std::time::Duration;

use grax::CollectedResultSet;
use grax_cli::{
    render_committed_json, render_committed_ndjson, render_committed_table, render_ddl_json,
    render_ddl_ndjson, render_ddl_table, render_plan_json, render_plan_ndjson, render_plan_table,
    DdlPresentation, MachineRenderError, TablePresentation,
};
use grax_wire::{WirePlanDocument, WirePlanNode};

// ================================================================================================
// Test 6 -- signature pinning for every non-plan renderer (compile-time)
// ================================================================================================

/// No runtime assertions **by design**: a change to any parameter type, return type, or arity is a
/// *compile* error here. Covers both the storage-free presentation renderers and the plan renderers
/// this sub-slice added, so the two families' signatures are pinned against each other too.
#[test]
#[allow(clippy::type_complexity)] // spelling the full type out IS the proof
fn every_non_plan_renderer_keeps_its_landed_signature() {
    // --- DDL family: takes a &DdlPresentation; table is infallible, machine formats are not. ---
    let _ddl_table: for<'a> fn(&'a DdlPresentation) -> String = render_ddl_table;
    let _ddl_json: for<'a> fn(&'a DdlPresentation) -> Result<String, MachineRenderError> =
        render_ddl_json;
    let _ddl_ndjson: for<'a> fn(&'a DdlPresentation) -> Result<String, MachineRenderError> =
        render_ddl_ndjson;

    // --- Committed family: payload-free, so it takes NOTHING. That zero-arity shape is itself
    // part of the landed contract (there is no acknowledgement payload to carry).
    let _committed_table: fn() -> String = render_committed_table;
    let _committed_json: fn() -> Result<String, MachineRenderError> = render_committed_json;
    let _committed_ndjson: fn() -> Result<String, MachineRenderError> = render_committed_ndjson;

    // --- Plan family (this sub-slice's own addition, Pass P2), pinned alongside its neighbours. ---
    let _plan_table: for<'a> fn(&'a WirePlanDocument) -> String = render_plan_table;
    let _plan_json: for<'a> fn(&'a WirePlanDocument) -> Result<String, MachineRenderError> =
        render_plan_json;
    let _plan_ndjson: for<'a> fn(&'a WirePlanDocument) -> Result<String, MachineRenderError> =
        render_plan_ndjson;

    // --- The tabular family. Note the deliberate asymmetry against every family above, all of
    // which take one presentation value: the tabular *table* renderer takes a `TablePresentation`
    // (which carries its own `elapsed`), while the tabular *machine* renderers take the already-
    // materialized `(columns, rows)` pair directly and carry no elapsed time at all -- the landed
    // "machine formats do not include elapsed time" contract, expressed in the signature itself.
    let _table_render: for<'a> fn(&'a TablePresentation) -> String = grax_cli::render_table;
    let _table_json: for<'a, 'b> fn(
        &'a [String],
        &'b [Vec<grax_wire::WireCell>],
    ) -> Result<String, MachineRenderError> = grax_cli::render_json;
    let _table_ndjson: for<'a, 'b> fn(
        &'a [String],
        &'b [Vec<grax_wire::WireCell>],
    ) -> Result<String, MachineRenderError> = grax_cli::render_ndjson;

    // --- The three `*_from_storage` wrappers: the ACTUAL worker/backend-facing surface. These are
    // what `statement_worker.rs` and `embedded_backend.rs` call in production, so they are the
    // signatures whose drift would break a real caller (round-1 review finding 2 -- an earlier
    // version of this test pinned only the lower-level functions they delegate to). Note
    // `render_table_from_storage` returns the DIFFERENT error type `RenderError`, not
    // `MachineRenderError` -- a landed asymmetry this pins explicitly.
    let _table_from_storage: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        Duration,
        &'b dyn grax_cli::RenderSource,
        &'c grax_cli::ObservationTap,
    ) -> Result<String, grax_cli::RenderError> = grax_cli::render_table_from_storage;
    let _json_from_storage: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        &'b dyn grax_cli::RenderSource,
        &'c grax_cli::ObservationTap,
    ) -> Result<String, MachineRenderError> = grax_cli::render_json_from_storage;
    let _ndjson_from_storage: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        &'b dyn grax_cli::RenderSource,
        &'c grax_cli::ObservationTap,
    ) -> Result<String, MachineRenderError> = grax_cli::render_ndjson_from_storage;

    // --- The two materializers, which are the only members of this family that touch storage (via
    // the `&dyn RenderSource` object seam) -- and the only place `Duration` enters the tabular path.
    let _materialize_table: for<'a, 'b> fn(
        &'a CollectedResultSet,
        Duration,
        &'b dyn grax_cli::RenderSource,
    ) -> Result<TablePresentation, MachineRenderError> = grax_cli::materialize_table;
    let _materialize_wire_rows: for<'a, 'b> fn(
        &'a CollectedResultSet,
        &'b dyn grax_cli::RenderSource,
    ) -> Result<
        Vec<Vec<grax_wire::WireCell>>,
        MachineRenderError,
    > = grax_cli::materialize_wire_rows;
}

/// Phase 6 Slice 6, sub-slice 6c, Story 1 (AC3): the DDL, `Committed`, and JSON/NDJSON renderer
/// families keep EXACTLY their pre-6c signatures -- no `TimingSelection`/`PresentationOptions`
/// parameter was added to any of them. Pinned separately from the table above so a future accidental
/// widening of one of these specific functions fails here with an unambiguous name, rather than only
/// showing up as a diff against the (deliberately identical) block above.
#[test]
#[allow(clippy::type_complexity)] // spelling the full type out IS the proof
fn ddl_committed_and_json_ndjson_renderers_take_no_timing_parameter() {
    let _ddl_table: for<'a> fn(&'a DdlPresentation) -> String = render_ddl_table;
    let _ddl_json: for<'a> fn(&'a DdlPresentation) -> Result<String, MachineRenderError> =
        render_ddl_json;
    let _ddl_ndjson: for<'a> fn(&'a DdlPresentation) -> Result<String, MachineRenderError> =
        render_ddl_ndjson;
    let _committed_table: fn() -> String = render_committed_table;
    let _committed_json: fn() -> Result<String, MachineRenderError> = render_committed_json;
    let _committed_ndjson: fn() -> Result<String, MachineRenderError> = render_committed_ndjson;
    let _table_json: for<'a, 'b> fn(
        &'a [String],
        &'b [Vec<grax_wire::WireCell>],
    ) -> Result<String, MachineRenderError> = grax_cli::render_json;
    let _table_ndjson: for<'a, 'b> fn(
        &'a [String],
        &'b [Vec<grax_wire::WireCell>],
    ) -> Result<String, MachineRenderError> = grax_cli::render_ndjson;
    let _json_from_storage: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        &'b dyn grax_cli::RenderSource,
        &'c grax_cli::ObservationTap,
    ) -> Result<String, MachineRenderError> = grax_cli::render_json_from_storage;
    let _ndjson_from_storage: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        &'b dyn grax_cli::RenderSource,
        &'c grax_cli::ObservationTap,
    ) -> Result<String, MachineRenderError> = grax_cli::render_ndjson_from_storage;
}

/// Pins the two new timing-aware entry points Story 1 adds, and their default-on compatibility
/// wrappers, so a future accidental drift in either is a compile error here rather than a surprise
/// at some later call site.
#[test]
#[allow(clippy::type_complexity)]
fn timing_aware_table_renderers_have_the_planned_signatures() {
    let _table_timed: for<'a> fn(&'a TablePresentation, grax_cli::TimingSelection) -> String =
        grax_cli::render_table_timed;
    let _table_render: for<'a> fn(&'a TablePresentation) -> String = grax_cli::render_table;
    let _table_from_storage_timed: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        Duration,
        &'b dyn grax_cli::RenderSource,
        grax_cli::TimingSelection,
        &'c grax_cli::ObservationTap,
    )
        -> Result<String, grax_cli::RenderError> = grax_cli::render_table_from_storage_timed;
    let _table_from_storage: for<'a, 'b, 'c> fn(
        &'a CollectedResultSet,
        Duration,
        &'b dyn grax_cli::RenderSource,
        &'c grax_cli::ObservationTap,
    ) -> Result<String, grax_cli::RenderError> = grax_cli::render_table_from_storage;
}

// ================================================================================================
// Test 7 -- family separation: no renderer is wired to another family's implementation
// ================================================================================================

fn ddl_fixture() -> DdlPresentation {
    DdlPresentation {
        job_id: 7,
        index_id: 3,
        generation: 1,
        state: grax_wire::WireIndexJobState::Building,
    }
}

fn plan_fixture() -> WirePlanDocument {
    WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 0,
            name: "Projection".to_string(),
            args: Vec::new(),
            children: Vec::new(),
            profile: None,
        }],
    }
}

/// Every renderer family still produces its **own** shape, and each `_ndjson` still delegates to
/// **its own** `_json` sibling.
///
/// Three near-identically-shaped `render_*_ndjson` one-liners sit adjacent in `presentation.rs`
/// after Pass P2, each of the form `render_*_json(x)`. This test's own contribution over the
/// existing single-family tests (which each already compare their own `_ndjson` to their own `_json`)
/// is the **pairwise-distinctness** check: without it, two families wired to one implementation would
/// satisfy every per-family test simultaneously. See this file's module doc for the corrected scope
/// of that claim (round-1 review finding 7).
#[test]
fn each_renderer_family_keeps_its_own_shape_and_its_own_ndjson_delegation() {
    let ddl = ddl_fixture();
    let plan = plan_fixture();

    let ddl_json = render_ddl_json(&ddl).unwrap();
    let committed_json = render_committed_json().unwrap();
    let plan_json = render_plan_json(&plan).unwrap();

    // (a) Each `_ndjson` equals ITS OWN `_json` -- the landed one-line-per-statement convention.
    assert_eq!(
        render_ddl_ndjson(&ddl).unwrap(),
        ddl_json,
        "render_ddl_ndjson must delegate to render_ddl_json"
    );
    assert_eq!(
        render_committed_ndjson().unwrap(),
        committed_json,
        "render_committed_ndjson must delegate to render_committed_json"
    );
    assert_eq!(
        render_plan_ndjson(&plan).unwrap(),
        plan_json,
        "render_plan_ndjson must delegate to render_plan_json"
    );

    // (b) ...and the three families are pairwise DISTINCT, so (a) cannot be satisfied by two
    // renderers having been wired to the same implementation.
    assert_ne!(
        ddl_json, committed_json,
        "the DDL and Committed families must not share an implementation"
    );
    assert_ne!(
        ddl_json, plan_json,
        "the DDL and Plan families must not share an implementation"
    );
    assert_ne!(
        committed_json, plan_json,
        "the Committed and Plan families must not share an implementation"
    );

    // (c) Each decodes to its own landed `WireResponseBody` variant -- the strongest form of
    // "own shape", since it pins the tagged wire discriminant rather than just string inequality.
    let decode = |s: &str| -> grax_wire::WireResponseBody {
        grax_wire::from_json::<grax_wire::WireResponse>(s)
            .expect("every machine render must decode as a WireResponse")
            .body
    };
    assert!(
        matches!(decode(&ddl_json), grax_wire::WireResponseBody::Ddl { .. }),
        "the DDL family must encode as WireResponseBody::Ddl"
    );
    assert!(
        matches!(
            decode(&committed_json),
            grax_wire::WireResponseBody::Committed
        ),
        "the Committed family must encode as WireResponseBody::Committed"
    );
    assert!(
        matches!(decode(&plan_json), grax_wire::WireResponseBody::Plan { .. }),
        "the Plan family must encode as WireResponseBody::Plan"
    );

    // (d) The human table forms are likewise distinct and each keeps its landed prefix -- a plan
    // must never render as a DDL/Committed acknowledgement, nor vice versa (AC7's "no plan is
    // emitted as tabular columns/rows", from the other direction).
    assert_eq!(render_committed_table(), "Committed");
    assert!(
        render_ddl_table(&ddl).starts_with("Job 7: "),
        "the DDL table form must keep its landed `Job N: ` prefix, got {:?}",
        render_ddl_table(&ddl)
    );
    let plan_table = render_plan_table(&plan);
    assert!(
        plan_table.starts_with("Projection[0]")
            && !plan_table.contains("Job ")
            && !plan_table.contains("Committed"),
        "the plan table form must be an indented tree, never a DDL/Committed acknowledgement, got \
         {plan_table:?}"
    );
}

/// A zero-row tabular result still renders through the non-plan tabular path -- proving
/// `render_table`/`render_json`/`render_ndjson` were not disturbed by Pass P2's edits to the same
/// file, on the edge case (empty rows) most likely to expose an off-by-one in a rewritten renderer.
///
/// Built as a `TablePresentation` literal rather than via `materialize_table`, deliberately: the
/// materializer needs a live `&dyn RenderSource`, and an empty result has no entity cells to
/// resolve, so a storage handle would add a database fixture for no proof value. (The materializer's
/// own storage-backed behavior is covered by `presentation_lifetime.rs`; its *signature* is pinned
/// by the test above.)
#[test]
fn an_empty_tabular_result_still_renders_through_the_non_plan_path() {
    let presentation = TablePresentation {
        columns: vec!["n".to_string()],
        rows: Vec::new(),
        elapsed: Duration::from_millis(1),
    };
    let rendered = grax_cli::render_table(&presentation);
    assert!(
        rendered.contains("Rows: 0 | Elapsed: "),
        "an empty tabular result must still render its landed zero-row footer, got {rendered:?}"
    );
    assert!(
        !rendered.contains("rows="),
        "a tabular result must never render plan profile markers, got {rendered:?}"
    );

    // The machine formats over the same empty result still produce their own landed envelope, and
    // still decode as `Rows` -- never as a plan.
    let empty_rows: Vec<Vec<grax_wire::WireCell>> = Vec::new();
    let json = grax_cli::render_json(&presentation.columns, &empty_rows).unwrap();
    let decoded: grax_wire::WireResponse = grax_wire::from_json(&json).unwrap();
    assert!(
        matches!(decoded.body, grax_wire::WireResponseBody::Rows { .. }),
        "an empty tabular result must still encode as WireResponseBody::Rows, got {:?}",
        decoded.body
    );
    // NDJSON's own framing differs from JSON's for the tabular family (header/row/stats records,
    // not one document) -- unlike the DDL/Committed/Plan families, whose `_ndjson` delegates to
    // `_json`. Asserting the difference pins that this family was NOT rewired into the delegating
    // shape its three neighbours use.
    let ndjson = grax_cli::render_ndjson(&presentation.columns, &empty_rows).unwrap();
    assert_ne!(
        ndjson, json,
        "the tabular family's NDJSON uses record framing, not the single-document delegation its \
         DDL/Committed/Plan neighbours use"
    );
}
