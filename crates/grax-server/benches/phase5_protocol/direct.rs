//! The paired direct runner over the embedded facade and `ExecutionService` (21c-S12).
//!
//! This is the FIRST story in this sub-slice to actually DISPATCH a query: S9 built the fixture
//! lifecycle, S10 built the dataset, S11 built the request-derivation seam — none of them executed
//! anything. [`run_paired`] executes [`super::workload::LogicalWorkload`]'s point-lookup against BOTH
//! execution paths over the SAME `Fixture`-owned database (already seeded with S10's dataset):
//!
//! - [`run_embedded`]: `grax::Session::run` directly against the database — a synchronous, in-process
//!   call with no admission queue, no lane, no service layer at all.
//! - [`run_service`]: `grax_server::ExecutionService::execute_query` against the fixture's real started
//!   service, driven synchronously via `Fixture::runtime().block_on(..)` (the same pattern
//!   `Fixture::teardown` already uses for `grax_server::shutdown`), then fully drains the returned
//!   `QueryOutcome::Read`'s `ServerReadHandle` into a flat row list (the same pattern
//!   `crates/grax-server/tests/phase5_gate.rs`'s own `drain` helper already uses).
//!
//! Both legs extract the SAME single-column-integer logical fact (`row_count`, `returned_key`) and
//! additionally record a [`Stage`] fact unique to how THAT leg executed — `Stage::Direct` for the
//! embedded leg (no lane concept exists for a synchronous in-process call) and `Stage::Lane("read")` for
//! the service leg (`execute_query`'s own authoritative per-statement lane classification, which the
//! embedded path structurally cannot produce). This story's own acceptance criterion is that the LOGICAL
//! result agrees between legs while the `Stage` genuinely does NOT — proving the two paths are tracked
//! separately, not conflated, before any later story (S13/S14's adapter legs, S15's canonical
//! measurement) attributes a timing delta to protocol overhead rather than the two paths disagreeing
//! about the answer. This story is explicitly non-timing: no elapsed-time measurement happens here.

use super::workload::LogicalWorkload;
use grax_core::{ResultCell, Value};
use grax_server::{ExecutionService, QueryOutcome};

/// Which execution path produced a [`DirectRunResult`] — a fact genuinely UNIQUE per leg (the embedded
/// facade has no lane concept at all; the service always classifies a statement into one), never
/// expected to agree between legs even when the LOGICAL result does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// The embedded facade: a synchronous, in-process call with no admission/dispatch mechanism.
    Direct,
    /// The service's own authoritative per-statement lane classification (`"read"`/`"write"`,
    /// `crates/grax-server/src/service.rs`).
    Lane(&'static str),
}

/// One leg's outcome: the logical fact this story's workload cares about, plus which [`Stage`]
/// produced it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectRunResult {
    pub(crate) row_count: usize,
    pub(crate) returned_key: i64,
    pub(crate) stage: Stage,
}

/// Both legs' outcomes, run against the SAME fixture/workload.
pub(crate) struct PairedRunResult {
    pub(crate) embedded: DirectRunResult,
    pub(crate) service: DirectRunResult,
}

/// The embedded/direct-facade leg: a synchronous, in-process call.
pub(crate) fn run_embedded(db: &grax::Database, workload: &LogicalWorkload) -> DirectRunResult {
    let request = workload.to_embedded_request();
    let result_set = db
        .session()
        .run(request.statement, request.parameters)
        .expect("the embedded point-lookup statement executes successfully");
    let (row_count, returned_key) = single_int_column(&result_set.rows);
    DirectRunResult {
        row_count,
        returned_key,
        stage: Stage::Direct,
    }
}

/// Extracts `(row_count, the sole returned Int value)` from a single-column integer result set — this
/// story's workload (`n.key AS key`) always returns exactly this shape. Panics with a precise message on
/// any other shape, matching `crates/grax/tests/embedded_gate.rs`'s own `int_at`-style extraction
/// precedent — a genuine programming-error guard, not a validated-input scenario.
fn single_int_column(rows: &[Vec<ResultCell>]) -> (usize, i64) {
    assert_eq!(
        rows.len(),
        1,
        "the point-lookup workload expects exactly one row, got {rows:?}"
    );
    let value = match &rows[0][..] {
        [ResultCell::Value(Value::Int(i))] => *i,
        other => panic!("expected a single Int cell, got {other:?}"),
    };
    (rows.len(), value)
}

/// The service leg: `execute_query` driven synchronously via `runtime.block_on`, fully draining the
/// returned live read handle before returning.
pub(crate) fn run_service(
    service: &ExecutionService,
    runtime: &tokio::runtime::Runtime,
    workload: &LogicalWorkload,
) -> DirectRunResult {
    let request = workload.to_service_request();
    let mut lane_out: Option<&'static str> = None;
    let outcome = runtime
        .block_on(service.execute_query(
            request.mode,
            request.statement,
            request.parameters,
            None,
            &mut lane_out,
        ))
        .expect("the service point-lookup statement returned rows");
    let mut handle = match outcome {
        QueryOutcome::Read(handle) => handle,
        QueryOutcome::Write(_) => panic!("a read statement must route to QueryOutcome::Read"),
    };
    let rows: Vec<Vec<ResultCell>> = runtime.block_on(async {
        let mut rows = Vec::new();
        while let Some(batch) = handle
            .next_batch()
            .await
            .expect("draining the service read handle succeeds")
        {
            rows.extend(batch.into_rows());
        }
        rows
    });
    let (row_count, returned_key) = single_int_column(&rows);
    let stage = Stage::Lane(lane_out.expect("a completed read statement reports its lane"));
    DirectRunResult {
        row_count,
        returned_key,
        stage,
    }
}

/// Runs both legs against the same fixture/workload.
pub(crate) fn run_paired(
    fixture: &super::fixture::Fixture,
    workload: &LogicalWorkload,
) -> PairedRunResult {
    PairedRunResult {
        embedded: run_embedded(fixture.database(), workload),
        service: run_service(fixture.service(), fixture.runtime(), workload),
    }
}
