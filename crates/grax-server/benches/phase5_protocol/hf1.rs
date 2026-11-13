//! HF-1 witness producer: point lookup by index, hot (`spec/perf-contract.md` §1, "p99 < 1 ms",
//! embedded, single query) (21c-S24).
//!
//! Unlike 21c-S11's `LogicalWorkload::point_lookup` (deliberately PARAMETERIZED — `grax-query`'s
//! optimizer only ever seeds an `IndexSeekScan` off an inline pattern-property filter whose value is a
//! bare `ExprKind::Literal`, never `ExprKind::Parameter`, confirmed by `index_residual_matches_scan`,
//! `crates/grax-query/tests/phase4_gate.rs` — see `workload.rs`'s own module doc), HF-1 requires
//! demonstrating a genuinely INDEX-SEEK-ACCELERATED point lookup; see
//! `cap.a3.index_seek.inline_literal_equality`. [`hf1_indexed_statement`] builds its
//! own LITERAL-valued statement text directly against the same `BenchNode`/`key` dataset shape
//! (21c-S10) — out of `LogicalWorkload`'s own scope (it stays fixed/parameterized for the two canonical
//! cross-surface measurements it already serves).
//!
//! [`assert_index_seek_eligible`] dispatches an `EXPLAIN` of that exact statement text through the
//! fixture's real started service (the embedded facade rejects `EXPLAIN` outright as
//! `grax::Error::Unsupported` — `crates/grax/tests/embedded_gate.rs`'s own
//! `explain_and_profile_are_side_effect_free` — so this witness's own pre-flight eligibility check must
//! go through the service, even though its actual timed samples are collected via the embedded facade
//! below), asserting the returned [`grax_core::PublicPlanDocument`] genuinely contains an
//! `IndexSeekScan` node anywhere in its plan tree — never silently accepting a degraded `LabelScan` plan
//! as "index-seek-eligible" evidence; see `cap.a3.index_seek.inline_literal_equality`.
//!
//! [`collect_hf1_samples`] warms the embedded path once (one untimed dispatch — this sub-slice's own
//! established "hot" cache-state convention, `ReproducibilityMetadata::cache_state`), then collects
//! [`HF1_SAMPLE_SIZE`] raw single-query samples via a dedicated, Criterion-independent timing loop (this
//! witness registers no `bench_function` for its own actual evidence at all — matching
//! `harness::protocol_overhead`'s own established S22 "never `Bencher::iter_custom`" rationale: this
//! witness's ONLY measurement mechanism is its own dedicated loop; the bench crate root's own
//! Criterion-registered wiring separately registers one trivial `bench_function` purely for Criterion's
//! own statistical/HTML reporting, decoupled from this evidence). Every execution's returned key is
//! asserted to equal `key_value` before its timing is accepted into the sample vector — a logic
//! regression can never silently become a "fast" timing sample.

use grax::{Database, Value};
use grax_core::{PublicPlanNode, ResultCell, StatementOutcome};
use grax_server::{ExecutionService, QueryMode, QueryOutcome};
use std::collections::HashMap;
use std::time::Instant;

/// The raw per-iteration sample count this witness collects — matches
/// `harness::protocol_overhead::PROTOCOL_OVERHEAD_SAMPLE_SIZE`'s own established convention (21c-S22),
/// applied here as HF-1's own independent constant since this witness has no Criterion registration to
/// keep it in sync with.
pub(crate) const HF1_SAMPLE_SIZE: usize = 100;

/// Builds the literal-valued point-lookup statement text this witness requires — inlining `key_value`
/// directly into the statement text so `grax-query`'s optimizer can seed an `IndexSeekScan` (never
/// possible for a bound parameter; see module doc).
pub(crate) fn hf1_indexed_statement(key_value: i64) -> String {
    format!("MATCH (n:BenchNode {{key: {key_value}}}) RETURN n.key AS key")
}

/// Recursively searches `node` and its descendants for an `IndexSeekScan` operator.
fn plan_contains_index_seek_scan(node: &PublicPlanNode) -> bool {
    node.name == "IndexSeekScan" || node.children.iter().any(plan_contains_index_seek_scan)
}

/// Dispatches `EXPLAIN <hf1_indexed_statement(key_value)>` through `service` (the embedded facade
/// rejects `EXPLAIN` outright; see module doc), panicking with a precise message unless the returned
/// plan genuinely contains an `IndexSeekScan` node — this witness's own structural proof that its
/// statement is index-seek-eligible, not merely a `LabelScan` residual filter; see
/// `cap.a3.index_seek.inline_literal_equality`. Uses `QueryMode::Read`,
/// matching `crates/grax-server/tests/phase5_gate.rs`'s own `http_explain_profile_core` precedent for
/// `EXPLAIN` of a read statement.
pub(crate) fn assert_index_seek_eligible(
    service: &ExecutionService,
    runtime: &tokio::runtime::Runtime,
    key_value: i64,
) {
    let statement = format!("EXPLAIN {}", hf1_indexed_statement(key_value));
    let mut lane_out: Option<&'static str> = None;
    let outcome = runtime
        .block_on(service.execute_query(
            QueryMode::Read,
            statement,
            HashMap::new(),
            None,
            &mut lane_out,
        ))
        .expect("EXPLAIN of the HF-1 literal statement returned a plan");
    let plan = match outcome {
        QueryOutcome::Write(StatementOutcome::Plan { plan }) => plan,
        QueryOutcome::Write(other) => panic!(
            "EXPLAIN must yield StatementOutcome::Plan, got a different StatementOutcome: {other:?}"
        ),
        QueryOutcome::Read(_) => {
            panic!("EXPLAIN must yield QueryOutcome::Write, got QueryOutcome::Read")
        }
    };
    assert!(
        plan.segments.iter().any(plan_contains_index_seek_scan),
        "expected the HF-1 literal point-lookup statement to plan through an IndexSeekScan, got {plan:?}"
    );
}

/// One HF-1 raw execution: dispatches the literal-valued statement (`hf1_indexed_statement`) directly
/// against `db`'s already-seeded `BenchNode`/`key` dataset (21c-S10) via the embedded facade — no
/// service, no lane, matching `spec/perf-contract.md`'s own HF-1 wording ("embedded, single query").
/// Panics with a precise message if the returned shape does not match the expected single
/// `(key_value)` row — a genuine logic-correctness guard, matching `direct.rs`'s own
/// `single_int_column` precedent (not reused directly here since that helper is private to
/// `direct.rs`).
pub(crate) fn run_hf1_query(db: &Database, key_value: i64) -> i64 {
    let statement = hf1_indexed_statement(key_value);
    let result_set = db
        .session()
        .run(&statement, HashMap::new())
        .expect("the HF-1 literal-valued point-lookup statement executes successfully");
    assert_eq!(
        result_set.rows.len(),
        1,
        "HF-1 point lookup expects exactly one row, got {:?}",
        result_set.rows
    );
    match &result_set.rows[0][..] {
        [ResultCell::Value(Value::Int(returned_key))] => *returned_key,
        other => panic!("expected a single Int cell, got {other:?}"),
    }
}

/// Collects [`HF1_SAMPLE_SIZE`] raw HF-1 samples against `db`'s already-seeded dataset, targeting
/// `key_value`. Warms the path once (one untimed dispatch) before sampling begins, then times each of
/// `HF1_SAMPLE_SIZE` dispatches individually via a dedicated, Criterion-independent loop (see module
/// doc). Every execution's returned key is asserted to equal `key_value` before its timing is accepted.
pub(crate) fn collect_hf1_samples(db: &Database, key_value: i64) -> Vec<u64> {
    assert_eq!(run_hf1_query(db, key_value), key_value);

    let mut samples_nanos = Vec::with_capacity(HF1_SAMPLE_SIZE);
    for _ in 0..HF1_SAMPLE_SIZE {
        let start = Instant::now();
        let returned_key = run_hf1_query(db, key_value);
        let elapsed_nanos = start.elapsed().as_nanos() as u64;
        assert_eq!(returned_key, key_value);
        samples_nanos.push(elapsed_nanos);
    }
    samples_nanos
}
