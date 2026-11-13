//! Space-amplification gate (phase-1, perf-contract §2 — **host-independent**, laptop-gate-able).
//! Measures the schema's logical encoded size against the **backend's actually-stored bytes** and the
//! on-disk file, counting the *full* per-edge B+E cost (B = `out_adj`+`in_adj`, E = the single
//! `out_pair` table, the degree + self-loop counters, and the `edges` record — not the out-side-only
//! undercount the P0B spike showed).
//!
//! **Finding (decomposition of file/logical):** `= framing(stored/logical) × slack(file/stored)`.
//! On this host framing ≈ **1.06×** (redb stores the full B+E footprint with ~6% B-tree framing
//! overhead — the layout is space-efficient, ≤3× with wide margin), while slack ≈ **3.96×** is redb
//! free-page/region space that `compact()` does **not** return to the OS (the file stays near its
//! build-time high-water mark — a known embedded-store trait, an *ops/reclaim* concern, not a B+E
//! inefficiency; mitigation = compact-to-a-fresh-file). So the **layout gate** asserts on
//! framing (≤3×); the file-size figure is reported and guarded only by a loose regression tripwire.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId};
use grax_storage::{Database, MeasurementAvailability, SegmentOutcome, SpaceReport};
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};

/// Build `build`, compact, and return `(report, backend stored bytes, on-disk file size)`.
fn measure(tag: &str, build: impl FnOnce(&Database)) -> (SpaceReport, u64, u64) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let measurements = {
        let db = owned.handle_mut();
        build(db);
        db.maintain().unwrap();
        db.lifecycle_measurements().unwrap()
    };
    owned.close().unwrap();
    let MeasurementAvailability::Available(stored) = measurements.backend_stored_bytes else {
        panic!("the backend must report stored bytes")
    };
    (measurements.logical, stored, measurements.physical_bytes)
}

/// Prints the full decomposition; returns `(framing = stored/logical, amp = file/logical)`.
fn print_report(tag: &str, r: &SpaceReport, stored: u64, file_len: u64) -> (f64, f64) {
    let logical = r.logical_total();
    let amp = file_len as f64 / logical as f64;
    let framing = stored as f64 / logical as f64;
    let slack = file_len as f64 / stored as f64;
    eprintln!(
        "[space:{tag}] file/logical={amp:.2}x = framing(stored/logical)={framing:.2}x × slack(file/stored)={slack:.2}x\n  \
         logical={logical} stored={stored} file={file_len}\n  \
         node_records={} edge_records={} B(adj)={} E(pair)={} counters={} label_index={} stats_meta={} prop_index={}\n  \
         E additive share of logical = {:.1}%",
        r.node_records,
        r.edge_records,
        r.b_adjacency,
        r.e_pair_index,
        r.degree_counters,
        r.label_index,
        r.stats_meta,
        r.prop_index,
        r.e_pair_index as f64 / logical as f64 * 100.0,
    );
    (framing, amp)
}

/// The layout space-amplification gate: the backend's stored footprint vs the schema's logical
/// size. This is the metric that measures whether **B+E** blows up the data (it doesn't — ~1.06×).
/// The ≤3× perf-contract §2 figure applies here (comfortably met).
const FRAMING_GATE: f64 = 3.0;
/// Loose regression tripwire on the raw on-disk file (dominated by non-shrinking redb free-page
/// slack, not layout). Not a contract floor — just catches a gross regression.
const FILE_TRIPWIRE: f64 = 6.0;

#[test]
fn space_amplification_narrow() {
    let (r, stored, file_len) = measure("narrow", |db| {
        datasets::build_chain(db, 50_000).unwrap();
    });
    let (framing, amp) = print_report("narrow", &r, stored, file_len);
    assert!(
        framing <= FRAMING_GATE,
        "narrow layout footprint {framing:.2}x exceeds the ≤3x contract"
    );
    assert!(
        amp <= FILE_TRIPWIRE,
        "narrow file amplification {amp:.2}x regressed past {FILE_TRIPWIRE}x"
    );
}

#[test]
fn space_amplification_wide_props() {
    let (r, stored, file_len) = measure("wide", |db| {
        datasets::build_wide(db, 20_000, 6).unwrap();
    });
    let (framing, amp) = print_report("wide", &r, stored, file_len);
    assert!(
        framing <= FRAMING_GATE,
        "wide layout footprint {framing:.2}x exceeds the ≤3x contract"
    );
    assert!(
        amp <= FILE_TRIPWIRE,
        "wide file amplification {amp:.2}x regressed past {FILE_TRIPWIRE}x"
    );
}

#[test]
fn space_amplification_supernode() {
    let (r, stored, file_len) = measure("supernode", |db| {
        datasets::build_supernode(db, 100_000).unwrap();
    });
    let (framing, amp) = print_report("supernode", &r, stored, file_len);
    assert!(
        framing <= FRAMING_GATE,
        "supernode layout footprint {framing:.2}x exceeds the ≤3x contract"
    );
    assert!(
        amp <= FILE_TRIPWIRE,
        "supernode file amplification {amp:.2}x regressed past {FILE_TRIPWIRE}x"
    );
}

/// P3 scope item 7's "index write-amplification" gate: a fully backfilled `Online` property index's
/// own layout, on top of the base B+E graph. `build_wide` already gives every node `LabelId(0)` +
/// `PropKeyId(0)`, so this indexes an existing property rather than adding a bespoke one.
#[test]
fn space_amplification_property_index() {
    let (r, stored, file_len) = measure("propindex", |db| {
        datasets::build_wide(db, 50_000, 3).unwrap();
        let job_id = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
        loop {
            match db.run_index_job_segment(job_id, 5_000).unwrap() {
                SegmentOutcome::Progressed => continue,
                SegmentOutcome::Completed => break,
                SegmentOutcome::NoOp => panic!("a job just discovered fresh must never be a no-op"),
            }
        }
    });
    assert!(
        r.prop_index > 0,
        "the index must have actually indexed something, or this gate is vacuous"
    );
    let (framing, amp) = print_report("propindex", &r, stored, file_len);
    assert!(
        framing <= FRAMING_GATE,
        "prop_index layout footprint {framing:.2}x exceeds the ≤3x contract"
    );
    assert!(
        amp <= FILE_TRIPWIRE,
        "prop_index file amplification {amp:.2}x regressed past {FILE_TRIPWIRE}x"
    );
}
