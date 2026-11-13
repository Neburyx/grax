//! The Phase 5 Slice 21c checked raw-sample statistics aggregator (21c-S8).
//!
//! Computes a genuine p99 latency from raw per-iteration nanosecond samples via
//! [`super::evidence::nearest_rank_p99`] — the EXACT SAME nearest-rank formula 21c-S6 already uses to
//! cross-check a claimed `p99_nanos` — rather than re-deriving the same math a second time, so the two
//! stories share one percentile definition. [`checked_p99_nanos`]/[`latency_evidence_from_samples`] are
//! the checked, non-panicking entry points for a caller that has not already verified non-emptiness (the
//! way 21c-S6's own `validate_evidence_record` call site does). [`checked_items_per_second`] computes a
//! throughput rate via `checked_mul`/`checked_div`, never a panic or a silently wrapped/truncated result.
//! This module is pure, deterministic, in-memory statistics — it neither times anything, touches the
//! filesystem, nor evaluates performance against `spec/perf-contract.md` (21e's job).

use super::evidence::{nearest_rank_p99, LatencyEvidence};

/// Computes a genuine p99 latency from raw per-iteration nanosecond samples. Returns `None` for an empty
/// sample set (a percentile is undefined over zero samples; [`nearest_rank_p99`] itself panics on empty
/// input, since every existing call site already guards non-emptiness) — the checked, non-panicking entry
/// point for a caller that has not already verified this.
pub(crate) fn checked_p99_nanos(samples: &[u64]) -> Option<u64> {
    if samples.is_empty() {
        None
    } else {
        Some(nearest_rank_p99(samples))
    }
}

/// Builds a [`LatencyEvidence`] whose `p99_nanos` is genuinely computed from `samples` via
/// [`checked_p99_nanos`] — never a caller-supplied, potentially-substituted value. Returns `None` for an
/// empty sample set (mirroring [`checked_p99_nanos`]).
pub(crate) fn latency_evidence_from_samples(samples: Vec<u64>) -> Option<LatencyEvidence> {
    let p99_nanos = checked_p99_nanos(&samples)?;
    Some(LatencyEvidence {
        p99_nanos,
        samples_nanos: samples,
    })
}

/// Computes a throughput rate (items per second, truncated to an integer) from `items_completed` observed
/// over `elapsed_nanos`, via `checked_mul`/`checked_div` — `None` if `elapsed_nanos` is zero (`checked_div`
/// already returns `None` for a zero divisor, so no separate branch is needed — a rate is undefined over
/// zero elapsed time) or if `items_completed * 1_000_000_000` would overflow `u64`, never a panic or a
/// silently wrapped/truncated result. `ThroughputEvidence` (21c-S5) stores only the raw
/// `items_completed`/`elapsed_nanos` counts — this function is the shared, checked way any later reader
/// (a real benchmark, or 21e) derives a rate from them, rather than each computing it ad hoc.
pub(crate) fn checked_items_per_second(items_completed: u64, elapsed_nanos: u64) -> Option<u64> {
    items_completed
        .checked_mul(1_000_000_000)?
        .checked_div(elapsed_nanos)
}
