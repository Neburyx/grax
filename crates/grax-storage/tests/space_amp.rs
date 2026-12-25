//! Space-amplification gate (phase-1, perf-contract §2 — **host-independent**, laptop-gate-able).
//! Measures the schema's logical encoded size against the **backend's actually-stored bytes** and the
//! on-disk file, counting the *full* per-edge B+E cost (B = `out_adj`+`in_adj`, E = the single
//! `out_pair` table, the degree + self-loop counters, and the `edges` record — not the out-side-only
//! undercount the P0B spike showed).
//!
//! **Finding (decomposition of file/logical):** `= framing(stored/logical) × slack(file/stored)`.
//! History, measured on redb, which this engine replaced: framing ≈ **1.06×** and slack ≈ **3.96×**,
//! the slack being free space its compaction did not return to the OS. Those figures do not describe
//! the current engine. Framing is asserted (≤3×) for the engine's overhead; the layout is bounded in
//! bytes per edge and per index entry. The file-size figure is reported and guarded only by a loose
//! regression tripwire.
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

/// The engine's own overhead: the backend's stored bytes against the schema's logical size, under
/// the ≤3× perf-contract §2 figure. The logical size already counts every B and E row, so extra
/// rows raise both sides; the per-edge and per-entry limits below bound the layout itself.
const FRAMING_GATE: f64 = 3.0;
/// The most adjacency, pair and degree-counter bytes one edge of a chain may take. The report
/// counts these rows at fixed widths, so the limit catches extra rows, not wider ones.
const CHAIN_BYTES_PER_EDGE: f64 = 140.0;
/// The same for a supernode, whose leaves hold one degree counter each.
const SUPERNODE_BYTES_PER_EDGE: f64 = 120.0;
/// The most property-index bytes, value counts included, one indexed node may take.
const INDEX_BYTES_PER_ENTRY: f64 = 70.0;

fn assert_bytes_per_edge(tag: &str, r: &SpaceReport, edges: u64, limit: f64) {
    let bytes = r.b_adjacency + r.e_pair_index + r.degree_counters;
    let per_edge = bytes as f64 / edges as f64;
    eprintln!("[space:{tag}] adjacency + pair + degree = {per_edge:.2} bytes/edge");
    assert!(
        per_edge <= limit,
        "{tag}: {per_edge:.2} adjacency, pair and degree bytes per edge exceed {limit}"
    );
}

/// Loose regression tripwire on the raw on-disk size (the engine's files, not the layout). Not a
/// contract floor — just catches a gross regression.
const FILE_TRIPWIRE: f64 = 6.0;

#[test]
fn space_amplification_narrow() {
    let mut edges = 0;
    let (r, stored, file_len) = measure("narrow", |db| {
        edges = datasets::build_chain(db, 50_000).unwrap().1;
    });
    assert_bytes_per_edge("narrow", &r, edges, CHAIN_BYTES_PER_EDGE);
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
    let mut edges = 0;
    let (r, stored, file_len) = measure("supernode", |db| {
        edges = datasets::build_supernode(db, 100_000).unwrap().1.len() as u64;
    });
    assert_bytes_per_edge("supernode", &r, edges, SUPERNODE_BYTES_PER_EDGE);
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
    let per_entry = r.prop_index as f64 / 50_000.0;
    eprintln!("[space:propindex] property index = {per_entry:.2} bytes/entry");
    assert!(
        per_entry <= INDEX_BYTES_PER_ENTRY,
        "{per_entry:.2} property-index bytes per entry exceed {INDEX_BYTES_PER_ENTRY}"
    );
    assert!(
        framing <= FRAMING_GATE,
        "prop_index layout footprint {framing:.2}x exceeds the ≤3x contract"
    );
    assert!(
        amp <= FILE_TRIPWIRE,
        "prop_index file amplification {amp:.2}x regressed past {FILE_TRIPWIRE}x"
    );
}
