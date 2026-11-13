//! HF-4 witness producer: single small commit latency (`Immediate` fsync) (`spec/perf-contract.md` §1,
//! "p99 < 5 ms | device-sensitive... recovery-mode = full-repair") (21c-S27).
//!
//! Unlike `harness::hf3` (a single sustained THROUGHPUT triple over many batched edges), this witness
//! returns to the many-raw-samples `LatencyEvidence` design (matching `harness::hf1`/`harness::hf2`,
//! 21c-S24/S25): [`collect_hf4_samples`] times [`HF4_SAMPLE_SIZE`] INDEPENDENT, isolated, small write
//! transactions individually, since HF-4's own contract criterion is about ONE isolated commit's
//! latency — the structural opposite of HF-3's own batched/bulk ingest scenario.
//!
//! [`seed_hf4_endpoints`] creates exactly TWO bare (unlabeled, property-less) nodes plus ONE bootstrap
//! edge between them, in ONE untimed write transaction. The bootstrap edge exists SOLELY so this
//! witness's own `ReproducibilityMetadata` can report a genuinely non-zero `dataset_edge_count` at the
//! moment metadata is constructed (`ReproducibilityMetadata::validate` rejects a zero
//! `dataset_node_count` OR `dataset_edge_count` — `MetadataError::EmptyDataset` — and this witness,
//! unlike HF-1/HF-2, has no pre-existing 21c-S10 dataset to report facts about) — it is never itself
//! timed or counted as one of the `HF4_SAMPLE_SIZE` samples below.
//!
//! [`run_hf4_commit`] uses `WriteTxn`'s own single-op `create_edge` (never `WriteTxn::ingest`/`Batch`,
//! this sub-slice's own established BULK path, 21c-S10/S26) between the SAME two seeded endpoints (a
//! legitimate multi-edge — this repository's data model places no uniqueness constraint on `(src, dst,
//! type)`, matching `dataset.rs`'s own established precedent) — the smallest possible mutation against
//! already-existing endpoints, avoiding a fresh node-creation cost inside the TIMED path. Every commit
//! goes through the storage layer's own DEFAULT `Durability::Immediate` path (unconditional,
//! `crates/grax-storage/src/db.rs`, matching 21c-S26's own established citation).
//!
//! **Timing genuinely covers the full commit through fsync completion (this story's own acceptance
//! requirement — "sample through commit completion so no cancellation/timeout can truncate the fsync
//! interval"):** each sample's `Instant` starts immediately before `begin_write()` and stops immediately
//! after `commit()` RETURNS — `commit()` is synchronous and does not return until the underlying redb
//! transaction's own `Durability::Immediate` fsync has completed, and this harness's own direct,
//! single-threaded dispatch against `grax_storage::Database` has no cancellation token, deadline, or
//! timeout mechanism anywhere in the call path that could interrupt or truncate that interval (unlike the
//! SERVER's own bounded writer-lane dispatch, `crates/grax-server/src/writer.rs`, deliberately out of
//! scope here — this witness measures the RAW storage-layer commit path directly, the same way
//! `dataset.rs`/`hf3.rs` already do, never through the server's own admission/cancellation machinery).

use grax::{Database, NodeId, PropMap, RelTypeId};
use std::time::Instant;

/// The raw per-iteration sample count this witness collects — matches
/// `harness::hf1::HF1_SAMPLE_SIZE`/`harness::hf2`'s own established convention (21c-S24/S25).
pub(crate) const HF4_SAMPLE_SIZE: usize = 100;

/// The two fixed endpoints (and their shared rel type) every [`run_hf4_commit`] call targets — created
/// once by [`seed_hf4_endpoints`], never per-sample.
pub(crate) struct Hf4Endpoints {
    pub(crate) src: NodeId,
    pub(crate) dst: NodeId,
    pub(crate) rel: RelTypeId,
}

/// Creates exactly two bare nodes plus one bootstrap edge between them, in ONE untimed write
/// transaction (via `WriteTxn`'s own single-op `create_node`/`create_edge`, matching 21c-S10's own
/// established bulk-path convention for SETUP, even though the bootstrap edge itself is a single-op
/// call, not a `Batch`). Panics on any unrecoverable storage failure — matching every other harness
/// fixture/dataset-setup function's own established precedent (21c-S9/S10/S26); this is bench-environment
/// setup, not a validated-input scenario.
pub(crate) fn seed_hf4_endpoints(db: &Database) -> Hf4Endpoints {
    let w = db
        .storage()
        .begin_write()
        .expect("beginning the HF-4 endpoint-seed write transaction succeeds");
    let rel = w
        .intern_reltype("BENCH_EDGE")
        .expect("interning the bench rel type succeeds");
    let src = w
        .create_node(Vec::new(), PropMap::new())
        .expect("creating the HF-4 source endpoint succeeds");
    let dst = w
        .create_node(Vec::new(), PropMap::new())
        .expect("creating the HF-4 destination endpoint succeeds");
    // One bootstrap edge — exists SOLELY so this witness's own metadata can report a genuinely
    // non-zero `dataset_edge_count` (see module doc) — never itself timed or counted as a sample.
    w.create_edge(src, dst, rel, PropMap::new())
        .expect("creating the HF-4 bootstrap edge succeeds");
    w.commit()
        .expect("committing the HF-4 endpoint seed succeeds");
    Hf4Endpoints { src, dst, rel }
}

/// ONE isolated small write transaction: a single-op `WriteTxn::create_edge` between the SAME two
/// seeded `endpoints`, committed through the storage layer's own default `Durability::Immediate` path
/// (see module doc). Panics on any unrecoverable storage failure, matching [`seed_hf4_endpoints`]'s own
/// established precedent.
pub(crate) fn run_hf4_commit(db: &Database, endpoints: &Hf4Endpoints) {
    let w = db
        .storage()
        .begin_write()
        .expect("beginning the HF-4 single-mutation write transaction succeeds");
    w.create_edge(endpoints.src, endpoints.dst, endpoints.rel, PropMap::new())
        .expect("creating the HF-4 single edge succeeds");
    // The default commit path: `WriteTxn` sets `Durability::Immediate` unconditionally
    // (`crates/grax-storage/src/db.rs`, matching 21c-S26's own established citation) — this ordinary
    // `commit()` call already IS the "existing Immediate durability path" the contract requires, and it
    // does not RETURN until the underlying fsync has completed.
    w.commit()
        .expect("committing the HF-4 single mutation succeeds");
}

/// Collects [`HF4_SAMPLE_SIZE`] raw HF-4 samples against `db`'s already-seeded `endpoints`. Warms the
/// path once (one untimed dispatch) before sampling begins, then times each of `HF4_SAMPLE_SIZE`
/// INDEPENDENT dispatches individually via a dedicated, Criterion-independent loop (see module doc for
/// why the timed interval genuinely covers full commit-through-fsync completion).
pub(crate) fn collect_hf4_samples(db: &Database, endpoints: &Hf4Endpoints) -> Vec<u64> {
    run_hf4_commit(db, endpoints); // untimed warm-up

    let mut samples_nanos = Vec::with_capacity(HF4_SAMPLE_SIZE);
    for _ in 0..HF4_SAMPLE_SIZE {
        let start = Instant::now();
        run_hf4_commit(db, endpoints);
        samples_nanos.push(start.elapsed().as_nanos() as u64);
    }
    samples_nanos
}
