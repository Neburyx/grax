//! HF-3 witness producer: sustained single-writer ingest, hot, batched commits (`spec/perf-contract.md`
//! §1, "≥ 50,000 edges/sec | Coordinator + `Immediate`; batch size documented with the number")
//! (21c-S26).
//!
//! Unlike `harness::hf1`/`harness::hf2` (both read-only over an already-built 21c-S10 dataset), this is
//! the FIRST witness in this division to exercise the single-writer/MVCC model directly: [`seed_hf3_nodes`]
//! creates a small, dedicated, UNLABELED node set (no property index — HF-3's own contract criterion is
//! about EDGE INGEST throughput, not point lookup) in one untimed write transaction, and
//! [`run_hf3_ingest_batches`] runs `batch_count` SEQUENTIAL batched edge-ingest write transactions
//! (`batch_size` edges each), each committed through the storage layer's own DEFAULT `Durability::
//! Immediate` path (`crates/grax-storage/src/db.rs` sets this unconditionally on every write transaction
//! — an ordinary `commit()` call already IS the "existing Immediate durability path" the contract
//! requires; there is no separate durability mode to opt into or accidentally bypass).
//!
//! **Smoke vs. dedicated-host workload shape (round-1 review finding):** a handful of small batches
//! completing in milliseconds is a short burst dominated by fsync/allocator-warm-up jitter, not the
//! "sustained" ingest run HF-3's own contract wording and `spec/perf-contract.md`'s own P1 stress note
//! (5,000 edges/commit, ~200 commits, ~17s) actually require. [`hf3_workload_shape`] therefore returns
//! ONE of two DIFFERENT shapes: [`HF3_SMOKE_BATCH_SIZE`]/[`HF3_SMOKE_BATCH_COUNT`] (small, fast, for an
//! ordinary developer/gate run) for a non-dedicated-host `RunMode`, and
//! [`HF3_DEDICATED_HOST_BATCH_SIZE`]/[`HF3_DEDICATED_HOST_BATCH_COUNT`] (matching the contract's own P1
//! methodology closely enough to be a genuine multi-second sustained run) for an acknowledged
//! dedicated-host candidate.
//!
//! This witness's own measurement is a SINGLE sustained throughput observation over the WHOLE batch
//! sequence (`Instant` spans from before the first batch's write transaction begins to after the last
//! batch's `commit()` returns) — unlike the two latency witnesses' own many-raw-samples design (21c-
//! S24/S25), `ThroughputEvidence`'s own schema (21c-S5) is a single `(items_completed, elapsed_nanos,
//! unit)` triple, not a `Vec` of samples, so there is no "collect many samples" analog here.
//!
//! The storage layer's own single-writer model (one `WriteTxn` holds the write permit at a time,
//! `crates/grax-storage/src/db.rs`'s own `WritePermit`) already structurally guarantees "one storage
//! writer at a time" — this module's own sequential-loop shape is simply the correct way a caller
//! exercises that EXISTING invariant, not a new enforcement mechanism this story introduces.
//!
//! **Verifying genuinely independent commits (round-1 review finding):** a final edge-count check alone
//! cannot distinguish `batch_count` separate transactions from one single combined transaction —
//! [`run_hf3_ingest_batches`] therefore reads the storage layer's own durable `commit_seq()` counter (an
//! `u64` advanced by EXACTLY one on every successful commit, `crates/grax-storage/src/db.rs`) both before
//! and after the loop, and asserts the delta equals `batch_count` exactly, exposing that same delta in
//! [`Hf3IngestResult::commits_performed`] so callers (and tests) can independently re-verify it too.

use grax::{Database, NodeId, PropMap, RelTypeId};
use std::time::Instant;

/// The number of bare (unlabeled, no properties) nodes [`seed_hf3_nodes`] creates — large enough to give
/// every ingest batch's edges a spread of distinct src/dst pairs. Fixed regardless of workload shape
/// (smoke or dedicated-host): HF-3's own contract criterion is about edge-ingest THROUGHPUT, not
/// distinct-neighbor fan-out, and this repository's own data model already permits repeated (multi-edge)
/// src/dst pairs (`dataset.rs`'s own established precedent), so a fixed, modest node pool is sufficient
/// even for the much larger dedicated-host edge count.
pub(crate) const HF3_NODE_COUNT: u32 = 50;

/// The smoke-mode batch size — small and fast, for an ordinary developer/gate run. NOT, by itself, a
/// "sustained" measurement (round-1 review finding) — see [`hf3_workload_shape`].
pub(crate) const HF3_SMOKE_BATCH_SIZE: usize = 500;

/// The smoke-mode batch count — see [`HF3_SMOKE_BATCH_SIZE`].
pub(crate) const HF3_SMOKE_BATCH_COUNT: usize = 5;

/// The dedicated-host batch size — matches `spec/perf-contract.md`'s own P1 stress note methodology
/// (5,000 edges/commit) closely enough to be a genuine sustained multi-second ingest run (round-1 review
/// finding), not a short burst dominated by fsync/allocator-warm-up jitter.
pub(crate) const HF3_DEDICATED_HOST_BATCH_SIZE: usize = 5_000;

/// The dedicated-host batch count — matches `spec/perf-contract.md`'s own P1 stress note methodology
/// (~200 commits) — see [`HF3_DEDICATED_HOST_BATCH_SIZE`].
pub(crate) const HF3_DEDICATED_HOST_BATCH_COUNT: usize = 200;

/// The batch size/count [`run_hf3_ingest_batches`] should exercise for one run — see
/// [`hf3_workload_shape`].
pub(crate) struct Hf3WorkloadShape {
    pub(crate) batch_size: usize,
    pub(crate) batch_count: usize,
}

/// Selects the smoke or dedicated-host workload shape (round-1 review finding — see module doc for why
/// a single small shape cannot honestly represent HF-3's own "sustained" contract wording for a genuine
/// dedicated-host run, while a large shape would make every ordinary developer/gate run needlessly
/// slow).
pub(crate) fn hf3_workload_shape(is_p5_dedicated_host: bool) -> Hf3WorkloadShape {
    if is_p5_dedicated_host {
        Hf3WorkloadShape {
            batch_size: HF3_DEDICATED_HOST_BATCH_SIZE,
            batch_count: HF3_DEDICATED_HOST_BATCH_COUNT,
        }
    } else {
        Hf3WorkloadShape {
            batch_size: HF3_SMOKE_BATCH_SIZE,
            batch_count: HF3_SMOKE_BATCH_COUNT,
        }
    }
}

/// One sustained HF-3 ingest run's raw result: the total edges committed, total elapsed wall-clock time,
/// and the number of independently-committed write transactions actually observed (via the storage
/// layer's own durable `commit_seq()` delta — round-1 review finding; see module doc).
pub(crate) struct Hf3IngestResult {
    pub(crate) edges_committed: u64,
    pub(crate) elapsed_nanos: u64,
    pub(crate) commits_performed: u64,
}

/// Creates [`HF3_NODE_COUNT`] bare nodes (no labels, no properties — no property index is built or
/// needed; HF-3's own contract criterion is about edge-ingest throughput, not point lookup) in ONE
/// untimed write transaction (via `WriteTxn::ingest`, matching 21c-S10's own established bulk-path
/// convention), interns the `BENCH_EDGE` rel type every batch in [`run_hf3_ingest_batches`] targets, and
/// returns both. Panics on any unrecoverable storage failure — matching every other harness
/// fixture/dataset-setup function's own established precedent (21c-S9/S10); this is bench-environment
/// setup, not a validated-input scenario.
pub(crate) fn seed_hf3_nodes(db: &Database) -> (Vec<NodeId>, RelTypeId) {
    let w = db
        .storage()
        .begin_write()
        .expect("beginning the HF-3 node-seed write transaction succeeds");
    let rel = w
        .intern_reltype("BENCH_EDGE")
        .expect("interning the bench rel type succeeds");
    let mut node_ids = Vec::with_capacity(HF3_NODE_COUNT as usize);
    w.ingest(|batch| {
        for _ in 0..HF3_NODE_COUNT {
            node_ids.push(batch.create_node(Vec::new(), PropMap::new())?);
        }
        Ok(())
    })
    .expect("ingesting the HF-3 seed nodes succeeds");
    w.commit().expect("committing the HF-3 seed nodes succeeds");
    (node_ids, rel)
}

/// Runs `batch_count` sequential batched edge-ingest write transactions (`batch_size` edges each, via
/// `WriteTxn::ingest`), each committed through the storage layer's own default `Durability::Immediate`
/// path (see module doc). Times the WHOLE sequence with one `Instant` pair, returning the TOTAL edges
/// committed, TOTAL elapsed nanoseconds, and the durably-observed commit count (`commit_seq` delta)
/// across all batches. `offset`'s modulo-based src/dst selection deterministically spreads edges across
/// the seeded node set without needing a PRNG — sufficient for a throughput measurement (unlike
/// `dataset.rs`'s own `structure_checksum`, this witness has no reproducibility-fingerprint requirement
/// over the exact edge shape, only a genuine committed edge COUNT). Panics on any unrecoverable storage
/// failure, or if the observed `commit_seq` delta does not equal `batch_count` exactly (round-1 review
/// finding: a regression collapsing every batch into one transaction must be caught here, not only by an
/// external test) — matching [`seed_hf3_nodes`]'s own established precedent. A mid-run failure leaves any
/// PRIOR batches' own already-committed edges durably intact (each batch is its own independent,
/// already-durable `WriteTxn`), but this function itself never returns a partial `Hf3IngestResult` from
/// an incomplete run (this sub-slice's own "an incomplete run is a failed evidence run" contract).
pub(crate) fn run_hf3_ingest_batches(
    db: &Database,
    node_ids: &[NodeId],
    rel: RelTypeId,
    batch_size: usize,
    batch_count: usize,
) -> Hf3IngestResult {
    let commit_seq_before = db
        .storage()
        .commit_seq()
        .expect("reading commit_seq before the HF-3 ingest run succeeds");
    let start = Instant::now();
    for batch_index in 0..batch_count {
        let w = db
            .storage()
            .begin_write()
            .expect("beginning an HF-3 ingest batch write transaction succeeds");
        w.ingest(|batch| {
            for i in 0..batch_size {
                let offset = batch_index * batch_size + i;
                let src = node_ids[offset % node_ids.len()];
                let dst = node_ids[(offset + 1) % node_ids.len()];
                batch.create_edge(src, dst, rel, PropMap::new())?;
            }
            Ok(())
        })
        .expect("ingesting an HF-3 batch succeeds");
        // The default commit path: `WriteTxn` sets `Durability::Immediate` unconditionally
        // (`crates/grax-storage/src/db.rs`) — this ordinary `commit()` call already IS the "existing
        // Immediate durability path" the contract requires; no separate opt-in exists.
        w.commit().expect("committing an HF-3 batch succeeds");
    }
    let elapsed_nanos = start.elapsed().as_nanos() as u64;
    let commit_seq_after = db
        .storage()
        .commit_seq()
        .expect("reading commit_seq after the HF-3 ingest run succeeds");
    let commits_performed = commit_seq_after - commit_seq_before;
    assert_eq!(
        commits_performed,
        batch_count as u64,
        "expected exactly {batch_count} independently committed write transactions (commit_seq delta), \
         got {commits_performed} — a regression collapsing batches into fewer transactions must not be \
         silently accepted as a genuine sustained-ingest measurement"
    );
    Hf3IngestResult {
        edges_committed: (batch_size * batch_count) as u64,
        elapsed_nanos,
        commits_performed,
    }
}
