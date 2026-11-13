//! HF-2 witness producer: 1-hop expansion, hot, moderate degree (`spec/perf-contract.md` §1, "p99 < 2
//! ms | one ordered adjacency scan, no per-neighbor edge fetch") (21c-S25).
//!
//! Mirrors `harness::hf1`'s own already-twice-reviewed structure (21c-S24): [`hf2_one_hop_statement`]
//! builds a LITERAL-valued one-hop statement directly against the same `BenchNode`/`key`/`BENCH_EDGE`
//! dataset shape (21c-S10) — the start node's literal key makes it index-seek-eligible, but this
//! witness's own contract criterion is about the EXPANSION mechanism ("one ordered adjacency scan, no
//! per-neighbor edge fetch"), an internal `grax-traverse` implementation property already independently
//! verified by that crate's own tests (e.g. `expand_into_uses_edges_between_not_full_scan`) — this
//! module does NOT re-verify the physical plan shape the way `harness::hf1::assert_index_seek_eligible`
//! does for HF-1 (out of this story's own scope).
//!
//! [`collect_hf2_samples`] warms the embedded path once (one untimed dispatch), then collects
//! [`HF2_SAMPLE_SIZE`] raw single-query samples via a dedicated, Criterion-independent timing loop —
//! this witness registers no `bench_function` for its own actual evidence at all (the bench crate root's
//! own Criterion wiring registers one trivial `bench_function` purely for Criterion's own
//! statistical/HTML reporting, decoupled from this evidence). Every execution's returned row COUNT is
//! asserted to equal the dataset's own configured out-degree before its timing is accepted into the
//! sample vector — a logic regression (e.g. a degree miscount) can never silently become a "fast" timing
//! sample.

use grax::{Database, Value};
use grax_core::ResultCell;
use std::collections::HashMap;
use std::time::Instant;

/// The raw per-iteration sample count this witness collects — matches
/// `harness::protocol_overhead::PROTOCOL_OVERHEAD_SAMPLE_SIZE`/`harness::hf1::HF1_SAMPLE_SIZE`'s own
/// established convention (21c-S22/S24).
pub(crate) const HF2_SAMPLE_SIZE: usize = 100;

/// Builds the literal-valued one-hop statement text this witness requires — inlining `key_value`
/// directly (matching `harness::hf1::hf1_indexed_statement`'s own established rationale) so the start
/// node is found via an index seek, then expands exactly one `BENCH_EDGE` hop; see
/// `cap.a3.index_seek.inline_literal_equality`.
pub(crate) fn hf2_one_hop_statement(key_value: i64) -> String {
    format!("MATCH (n:BenchNode {{key: {key_value}}})-[:BENCH_EDGE]->(m) RETURN m.key AS key")
}

/// One HF-2 raw execution: dispatches the literal-valued one-hop statement directly against `db`'s
/// already-seeded `BenchNode`/`BENCH_EDGE` dataset (21c-S10) via the embedded facade, asserting the
/// returned row COUNT exactly equals `expected_degree` (the dataset's own configured `edges_per_node`)
/// and that every row is a single `Int` cell. Returns the verified row count. Panics with a precise
/// message on any shape/count mismatch — a genuine logic-correctness guard, matching `harness::hf1::
/// run_hf1_query`'s own established precedent.
pub(crate) fn run_hf2_query(db: &Database, key_value: i64, expected_degree: usize) -> usize {
    let statement = hf2_one_hop_statement(key_value);
    let result_set = db
        .session()
        .run(&statement, HashMap::new())
        .expect("the HF-2 literal-valued one-hop statement executes successfully");
    assert_eq!(
        result_set.rows.len(),
        expected_degree,
        "HF-2 one-hop expansion returned {} rows, expected exactly {expected_degree} (the dataset's own \
         configured out-degree)",
        result_set.rows.len()
    );
    for row in &result_set.rows {
        match &row[..] {
            [ResultCell::Value(Value::Int(_))] => {}
            other => panic!("expected each one-hop row to be a single Int cell, got {other:?}"),
        }
    }
    result_set.rows.len()
}

/// Collects [`HF2_SAMPLE_SIZE`] raw HF-2 samples against `db`'s already-seeded dataset, targeting
/// `key_value` at `expected_degree`. Warms the path once (one untimed dispatch) before sampling begins,
/// then times each of `HF2_SAMPLE_SIZE` dispatches individually via a dedicated, Criterion-independent
/// loop (see module doc). Every execution's returned row count is asserted to equal `expected_degree`
/// before its timing is accepted.
pub(crate) fn collect_hf2_samples(
    db: &Database,
    key_value: i64,
    expected_degree: usize,
) -> Vec<u64> {
    run_hf2_query(db, key_value, expected_degree);

    let mut samples_nanos = Vec::with_capacity(HF2_SAMPLE_SIZE);
    for _ in 0..HF2_SAMPLE_SIZE {
        let start = Instant::now();
        let row_count = run_hf2_query(db, key_value, expected_degree);
        let elapsed_nanos = start.elapsed().as_nanos() as u64;
        assert_eq!(row_count, expected_degree);
        samples_nanos.push(elapsed_nanos);
    }
    samples_nanos
}
