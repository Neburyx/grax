//! Ad-hoc **stress / overload** exploration for the Phase-3 property-index surface — the indexing
//! counterpart to `stress_report.rs` (storage) and `grax-traverse`'s `stress_traverse.rs`.
//!
//! Every row runs in the default test runner; the two heaviest are in the `cpu-heavy` group (see
//! `.config/nextest.toml`) and the throughput rows run at a reduced scale. A debug build is ~10–30×
//! slower and CPU-bound on debug codegen, so throughput numbers are only meaningful in release:
//!
//! ```text
//! cargo test --release -p grax-storage --test stress_index -- --nocapture --test-threads=1
//! ```
//!
//! Throughput and latency are printed, not compared. The file covers the three P3 cost centres a query planner
//! actually pays: **backfill** (turning an existing property into an `Online` index), **maintenance
//! write-amplification** (the per-write cost of keeping `Online` indexes current), and **seek
//! latency** (the point/range/prefix lookups the future `IndexSeekScan` operator drives). Absolute
//! numbers are **indicative** on this dev laptop (macOS `F_FULLFSYNC`); authoritative wall-clock is
//! the pinned NVMe bench host (ADR-020). The pass/fail P3 index gates live elsewhere
//! (`space_amp.rs`, `prop_index_maintenance.rs`, `index_backfill.rs`).
//!
//! Sections 4–8 switch from raw throughput to **trying to break the DDL/maintenance/seek surface
//! with real OS threads** — the thing `prop_oracle.rs`'s single-threaded state machine structurally
//! cannot exercise (it interleaves ops one at a time; it never has two threads racing the same
//! `WriteGate` turn): concurrent seeks racing a live backfill, extreme value-skew cardinality
//! (many postings colliding on one encoded key), repeated CREATE/DROP churn (leak check), concurrent
//! `CREATE`/`DROP INDEX` racing on the *same* definition from multiple threads, and a full
//! `IndexScheduler` chaos run mixing a foreground writer, a DDL-toggling thread, and reader threads
//! all at once.
#![cfg(unix)]

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{
    Database, IndexReadProduct, IndexScheduler, IndexState, SchedulerConfig, SegmentOutcome,
    StorageError, WriteLimits,
};
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

type Props = BTreeMap<PropKeyId, Value>;

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

/// Drive a freshly-created index job to `Online` (or to a terminal drop), segment by segment.
fn run_to_completion(db: &Database, job: grax_storage::IndexJobId, batch: u64) {
    loop {
        match db.run_index_job_segment(job, batch).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("a job just discovered fresh must never be a no-op"),
        }
    }
}

/// One segment, retrying `StorageError::Busy`, which on this path is the write lane's admission refusal.
///
/// `Database::run_index_job_segment` claims the lane's single reserved maintenance slot and has no
/// retry of its own (`gate.rs`: a second concurrent maintenance waiter is refused with
/// `StorageError::Busy`, asserted by `bounded_foreground_waiters_reject`). Several threads driving
/// segments at once, as the DDL race does, therefore see that refusal by design; it is back-pressure
/// before any transaction begins, so the call can be repeated. Any other error is returned, and so
/// is the refusal itself once `BUSY_RETRY_LIMIT` attempts have been refused (the test then fails it).
fn segment_retrying_busy(
    db: &Database,
    job: grax_storage::IndexJobId,
    batch: u64,
    busy_retries: &AtomicU64,
) -> Result<SegmentOutcome, StorageError> {
    const BUSY_RETRY_LIMIT: u32 = 100_000;
    let mut attempts = 0;
    loop {
        match db.run_index_job_segment(job, batch) {
            Err(StorageError::Busy { .. }) if attempts < BUSY_RETRY_LIMIT => {
                attempts += 1;
                busy_retries.fetch_add(1, Ordering::Relaxed);
                thread::sleep(Duration::from_micros(200));
            }
            other => return other,
        }
    }
}

// ============================================================================================
// 1. Backfill throughput: turn an existing property on a large graph into an `Online` index.
//    This is the CREATE INDEX cost — a full label scan + per-node encode + one index insertion per entry,
//    committed segment by segment so it never holds one unbounded write open.
// ============================================================================================
#[test]
fn stress_index_backfill_throughput() {
    // Six segments: the backfill still spans several committed segments, which is what the entry and
    // distinct counts below guard. The throughput line is indicative only and scales with N.
    const N: u64 = 30_000;
    const SEGMENT: u64 = 5_000;
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("backfill").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // Every node gets LabelId(0)/LabelId(1) and props P0..P3 = "val-{j}-{k}" (distinct per node).
    let t = Instant::now();
    let (nodes, _edges) = datasets::build_wide(db, N, 4).unwrap();
    let build = t.elapsed();

    let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
    let t = Instant::now();
    run_to_completion(db, job, SEGMENT);
    let backfill = t.elapsed();

    let view = db.snapshot_read().unwrap();
    let (id, gen) = view
        .index_definition(0, 0)
        .unwrap()
        .expect("index registered");
    let entries = view.index_entry_count(id.get(), gen.get()).unwrap();
    let distinct = view.index_distinct_count(id.get(), gen.get()).unwrap();
    let footprint = db.lifecycle_measurements().unwrap().logical.prop_index;

    eprintln!(
        "\n=== INDEX BACKFILL (N = {nodes} nodes, segment = {SEGMENT}) ===\n\
         build graph      = {:.2}s\n\
         backfill→Online  = {:.2}s -> {:.0} nodes indexed/sec\n\
         entries          = {entries} (== N) | distinct values = {distinct} (== N, all unique)\n\
         index footprint  = {:.1} MiB -> {:.1} bytes/entry (k_gen 8 + OrderKey + NodeId 8, and value counts)",
        build.as_secs_f64(),
        backfill.as_secs_f64(),
        nodes as f64 / backfill.as_secs_f64(),
        mib(footprint),
        footprint as f64 / entries as f64,
    );
    assert_eq!(entries, N);
    assert_eq!(distinct, N);
    drop(view);
    owned.close().unwrap();
}

// ============================================================================================
// 2. Maintenance write-amplification: the steady-state cost of keeping `Online` indexes current.
//    Ingest the SAME workload into (a) a bare graph and (b) a graph with K `Online` indexes on the
//    props those nodes carry, then compare throughput. The ratio is the write-amplification factor.
// ============================================================================================
#[test]
fn stress_index_maintenance_write_amplification() {
    const M: u64 = 200_000;
    const K: u32 = 4; // four Online indexes maintained on every node insert
    const BATCH: u64 = 5_000;

    // One batched-ingest workload of M nodes, each with LabelId(0) and props P0..P{K-1}.
    fn ingest(db: &Database) -> Result<Duration, StorageError> {
        let t = Instant::now();
        let mut i = 0u64;
        while i < M {
            let end = (i + BATCH).min(M);
            let w = db.begin_write()?;
            w.ingest(|b| {
                for j in i..end {
                    let mut props = Props::new();
                    for k in 0..K {
                        props.insert(PropKeyId(k), Value::Str(format!("v-{j}-{k}")));
                    }
                    b.create_node(vec![LabelId(0)], props)?;
                }
                Ok(())
            })?;
            w.commit()?;
            i = end;
        }
        Ok(t.elapsed())
    }

    // (a) bare graph — no indexes.
    let authority_a =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("maint-bare").unwrap());
    let owned_a =
        OwnedTemporaryDatabase::create(&authority_a, |path| Database::create(path)).unwrap();
    let db_a = owned_a.handle();
    let t_bare = ingest(db_a).unwrap();

    // (b) K Online indexes created up front on an empty DB (backfill scans 0 nodes → instant Online),
    //     so the whole cost lands as per-insert maintenance rather than backfill.
    let authority_b =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("maint-indexed").unwrap());
    let owned_b =
        OwnedTemporaryDatabase::create(&authority_b, |path| Database::create(path)).unwrap();
    let db_b = owned_b.handle();
    for k in 0..K {
        let job = db_b.create_index(LabelId(0), PropKeyId(k)).unwrap();
        run_to_completion(db_b, job, BATCH);
    }
    let t_indexed = ingest(db_b).unwrap();

    // every Online index must have exactly M entries after the run.
    let view = db_b.snapshot_read().unwrap();
    for k in 0..K {
        let (id, gen) = view
            .index_definition(0, k)
            .unwrap()
            .expect("index registered");
        assert_eq!(
            view.index_entry_count(id.get(), gen.get()).unwrap(),
            M,
            "index P{k}"
        );
    }

    let bare = M as f64 / t_bare.as_secs_f64();
    let indexed = M as f64 / t_indexed.as_secs_f64();
    eprintln!(
        "\n=== INDEX MAINTENANCE WRITE-AMPLIFICATION (M = {M} nodes, K = {K} Online indexes) ===\n\
         no indexes       = {:.2}s -> {:.0} nodes/sec\n\
         {K} Online indexes = {:.2}s -> {:.0} nodes/sec\n\
         => write amplification = {:.2}x wall ({:.1}% slower per node to maintain {K} indexes;\n\
            {:.2}x per maintained index)",
        t_bare.as_secs_f64(),
        bare,
        t_indexed.as_secs_f64(),
        indexed,
        t_indexed.as_secs_f64() / t_bare.as_secs_f64(),
        (t_indexed.as_secs_f64() / t_bare.as_secs_f64() - 1.0) * 100.0,
        (t_indexed.as_secs_f64() / t_bare.as_secs_f64() - 1.0) / K as f64 + 1.0,
    );
    drop(view);
    owned_a.close().unwrap();
    owned_b.close().unwrap();
}

// ============================================================================================
// 3. Seek latency at scale: point / range / prefix lookups against a 30k `Online` generation,
//    contrasted with the O(label-size) candidate enumeration the index-free planner can't avoid.
// ============================================================================================
#[test]
fn stress_index_seek_at_scale() {
    // Still large enough that the `val-1*` range holds thousands of matches and a point seek has a
    // label scan to be contrasted with; the assertions are exact at any N with a unique middle key.
    const N: u64 = 30_000;
    const SEGMENT: u64 = 5_000;
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("seek").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    datasets::build_wide(db, N, 4).unwrap();
    let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
    run_to_completion(db, job, SEGMENT);

    let view = db.snapshot_read().unwrap();
    let key = IndexKey {
        label: LabelId(0),
        prop: PropKeyId(0),
    };
    let count = |pred: &Predicate| -> (Duration, u64) {
        let t = Instant::now();
        let seek = prop_seek(&view, key, pred, None).unwrap().expect("Online");
        let mut n = 0u64;
        for item in seek {
            item.unwrap();
            n += 1;
        }
        (t.elapsed(), n)
    };

    // (a) point lookup — exactly one node carries "val-{N/2}-0".
    let (t_eq, n_eq) = count(&Predicate::Eq(Value::Str(format!("val-{}-0", N / 2))));
    // (b) bounded range — every "val-1*" key (val-1, val-10.., val-100.., val-1xxxx).
    let (t_range, n_range) = count(&Predicate::Range {
        lo: Bound::Included(Value::Str("val-1".to_string())),
        hi: Bound::Excluded(Value::Str("val-2".to_string())),
    });
    // (c) STARTS WITH the same prefix (should match the same set as the range above).
    let (t_prefix, n_prefix) = count(&Predicate::Prefix("val-1".to_string()));

    // (d) the index-free fallback's mandatory step: enumerate ALL nodes carrying LabelId(0). A point
    //     lookup without an index must still visit every one of these candidates before filtering.
    let t = Instant::now();
    let mut scanned = 0u64;
    for item in view.label_cursor(0, None).unwrap() {
        item.unwrap();
        scanned += 1;
    }
    let t_scan = t.elapsed();

    eprintln!(
        "\n=== INDEX SEEK AT SCALE (N = {N} Online entries) ===\n\
         Eq  point   = {:>10.3?} -> {n_eq} match\n\
         Range val-1*= {:>10.3?} -> {n_range} matches\n\
         Prefix val-1= {:>10.3?} -> {n_prefix} matches\n\
         label scan  = {:>10.3?} -> {scanned} candidates (the index-free fallback's O(label) step)\n\
         => a point seek is ~{:.0}x faster than the label scan it replaces",
        t_eq,
        t_range,
        t_prefix,
        t_scan,
        t_scan.as_secs_f64() / t_eq.as_secs_f64().max(1e-9),
    );
    assert_eq!(n_eq, 1);
    // `val-1…` with N = 30,000: 1 + 10 + 100 + 1,000 + 10,000.
    assert_eq!(n_range, 11_111);
    assert_eq!(
        n_range, n_prefix,
        "Range val-1* and Prefix val-1 select the same set"
    );
    assert_eq!(scanned, N);
    drop(view);
    owned.close().unwrap();
}

// ============================================================================================
// 4. Concurrent seeks during backfill: reader threads hammer `prop_seek` on a generation while a
//    single thread drives its backfill to `Online` segment by segment (a tiny segment size to
//    maximize the `Building`-state window readers race against). Exercises the exact boundary
//    `prop_seek` documents -- `None` while not `Online`, `Some` once it is -- under real concurrent
//    access rather than the oracle's single-threaded interleaving.
// ============================================================================================
#[test]
fn stress_index_concurrent_seeks_during_backfill() {
    const N: u64 = 20_000;
    const SEGMENT: u64 = 250;
    const READERS: usize = 3;
    // The values `val-1…-0` with N = 20,000: 1 + 10 + 100 + 1,000 + 10,000.
    const MATCHES: usize = 11_111;
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("concurrent-seek").unwrap(),
    );
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    datasets::build_wide(db, N, 2).unwrap();
    let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let seeks_offline = Arc::new(AtomicU64::new(0));
    let seeks_online = Arc::new(AtomicU64::new(0));
    let key = IndexKey {
        label: LabelId(0),
        prop: PropKeyId(0),
    };
    // a bounded sub-range (not wide-open) so each reader iteration stays cheap regardless of how
    // many entries the backfill has landed so far -- O(matches), not O(current total).
    let pred = Predicate::Range {
        lo: Bound::Included(Value::Str("val-1".to_string())),
        hi: Bound::Excluded(Value::Str("val-2".to_string())),
    };

    let mut readers = Vec::new();
    for _ in 0..READERS {
        let db = db.clone();
        let stop = stop.clone();
        let seeks_offline = seeks_offline.clone();
        let seeks_online = seeks_online.clone();
        let pred = pred.clone();
        readers.push(thread::spawn(move || {
            let mut saw_online = false;
            while !stop.load(Ordering::Relaxed) {
                let view = db.snapshot_read().unwrap();
                match prop_seek(&view, key, &pred, None).unwrap() {
                    None => {
                        assert!(
                            !saw_online,
                            "must never fall back to None after this generation went Online"
                        );
                        seeks_offline.fetch_add(1, Ordering::Relaxed);
                    }
                    Some(seek) => {
                        saw_online = true;
                        let found = seek.map(Result::unwrap).count();
                        assert_eq!(found, MATCHES, "an offered index answers in full");
                        seeks_online.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    // The first segment waits for a reader that has met the building index.
    let met_by = Instant::now() + Duration::from_secs(30);
    while seeks_offline.load(Ordering::Relaxed) == 0 && Instant::now() < met_by {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        seeks_offline.load(Ordering::Relaxed) > 0,
        "no reader met the building index"
    );

    let t = Instant::now();
    loop {
        match db.run_index_job_segment(job, SEGMENT).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("a job just discovered fresh must never be a no-op"),
        }
    }
    let backfill = t.elapsed();

    // Wait, bounded, for a reader to complete a seek against the Online generation, then stop. A
    // fixed sleep would fail the final assertion on a loaded host whose readers were not scheduled.
    let observe_by = Instant::now() + Duration::from_secs(30);
    while seeks_online.load(Ordering::Relaxed) == 0 && Instant::now() < observe_by {
        thread::sleep(Duration::from_millis(5));
    }
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().unwrap();
    }

    let view = db.snapshot_read().unwrap();
    let (id, gen) = view.index_definition(0, 0).unwrap().unwrap();
    let entries = view.index_entry_count(id.get(), gen.get()).unwrap();

    eprintln!(
        "\n=== CONCURRENT SEEKS DURING BACKFILL (N = {N}, segment = {SEGMENT}, {READERS} readers) ===\n\
         backfill wall              = {:.2}s\n\
         reader seeks while Building (None) = {}\n\
         reader seeks while Online   (Some) = {}\n\
         final entries               = {entries} (== N)",
        backfill.as_secs_f64(),
        seeks_offline.load(Ordering::Relaxed),
        seeks_online.load(Ordering::Relaxed),
    );
    assert_eq!(entries, N);
    assert!(
        seeks_online.load(Ordering::Relaxed) > 0,
        "readers must have observed the Online transition"
    );
    drop(view);
    owned.close().unwrap();
}

// ============================================================================================
// 5. Extreme value skew: almost every node collapses onto ONE encoded key. This is the correctness
//    edge a compound `(order_key, NodeId)` posting list must get right -- many entries sharing the
//    identical `order_key` must all coexist, `distinct_count` must not conflate them with the
//    unique tail, and removing some of them must never disturb their siblings under the same key.
// ============================================================================================
#[test]
fn stress_index_high_skew_cardinality() {
    const N: u64 = 100_000;
    const HOT_FRACTION_DENOM: u64 = 100; // 1-in-100 unique, the rest collapse onto one shared value
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("skew").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let hot = Value::Str("HOT".to_string());
    let t = Instant::now();
    {
        let w = db.begin_write().unwrap();
        w.ingest(|b| {
            for i in 0..N {
                let val = if i % HOT_FRACTION_DENOM == 0 {
                    Value::Str(format!("unique-{i}"))
                } else {
                    hot.clone()
                };
                let mut props = Props::new();
                props.insert(PropKeyId(0), val);
                b.create_node(vec![LabelId(0)], props)?;
            }
            Ok(())
        })
        .unwrap();
        w.commit().unwrap();
    }
    let build = t.elapsed();

    let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
    let t = Instant::now();
    run_to_completion(db, job, 20_000);
    let backfill = t.elapsed();

    let unique_count = N / HOT_FRACTION_DENOM;
    let expected_hot = N - unique_count;
    let key = IndexKey {
        label: LabelId(0),
        prop: PropKeyId(0),
    };

    let view = db.snapshot_read().unwrap();
    let (id, gen) = view.index_definition(0, 0).unwrap().unwrap();
    let entries = view.index_entry_count(id.get(), gen.get()).unwrap();
    let distinct = view.index_distinct_count(id.get(), gen.get()).unwrap();

    let t = Instant::now();
    let hot_seek = prop_seek(&view, key, &Predicate::Eq(hot.clone()), None)
        .unwrap()
        .unwrap();
    let mut hot_count = 0u64;
    for item in hot_seek {
        item.unwrap();
        hot_count += 1;
    }
    let t_hot = t.elapsed();

    let t = Instant::now();
    let uniq_seek = prop_seek(
        &view,
        key,
        &Predicate::Eq(Value::Str("unique-0".to_string())),
        None,
    )
    .unwrap()
    .unwrap();
    let mut uniq_count = 0u64;
    for item in uniq_seek {
        item.unwrap();
        uniq_count += 1;
    }
    let t_uniq = t.elapsed();

    eprintln!(
        "\n=== HIGH-SKEW CARDINALITY (N = {N}, 1-in-{HOT_FRACTION_DENOM} unique) ===\n\
         build            = {:.2}s\n\
         backfill->Online = {:.2}s\n\
         entries  = {entries} (== N) | distinct = {distinct} (== {unique_count} unique + 1 hot key)\n\
         Eq(HOT)    -> {hot_count:>7} matches in {t_hot:>10.3?}\n\
         Eq(unique) -> {uniq_count:>7} match  in {t_uniq:>10.3?}\n\
         => {:.0}x fan-out difference for the *same predicate shape*, purely from value skew",
        build.as_secs_f64(),
        backfill.as_secs_f64(),
        hot_count as f64 / uniq_count.max(1) as f64,
    );
    assert_eq!(entries, N);
    assert_eq!(distinct, unique_count + 1);
    assert_eq!(hot_count, expected_hot);
    assert_eq!(uniq_count, 1);

    // Correctness under removal from a massively-shared key: deleting some of the hot-key siblings
    // must shrink `entries` and the Eq(HOT) result set by exactly that many, leave `distinct`
    // untouched (the shared key itself is still present), and never leave a deleted node behind.
    const DELETE: u64 = 500;
    let to_delete: Vec<NodeId> = (0..N)
        .filter(|i| i % HOT_FRACTION_DENOM != 0)
        .take(DELETE as usize)
        .map(NodeId)
        .collect();
    for &n in &to_delete {
        db.delete_node(n).unwrap();
    }

    let view2 = db.snapshot_read().unwrap();
    let entries2 = view2.index_entry_count(id.get(), gen.get()).unwrap();
    let distinct2 = view2.index_distinct_count(id.get(), gen.get()).unwrap();
    let hot_seek2 = prop_seek(&view2, key, &Predicate::Eq(hot), None)
        .unwrap()
        .unwrap();
    let remaining: BTreeSet<u64> = hot_seek2.map(|r| r.unwrap().get()).collect();

    eprintln!(
        "after deleting {DELETE} hot-key siblings: entries {entries}->{entries2}, distinct {distinct}->{distinct2}, Eq(HOT) {hot_count}->{}",
        remaining.len()
    );
    assert_eq!(entries2, entries - DELETE);
    assert_eq!(
        distinct2, distinct,
        "removing hot-key siblings must never disturb the shared key's distinct-count slot"
    );
    assert_eq!(remaining.len() as u64, expected_hot - DELETE);
    for d in &to_delete {
        assert!(
            !remaining.contains(&d.get()),
            "deleted node {d:?} must not still be findable under the shared hot key"
        );
    }
    drop(view2);
    drop(view);
    owned.close().unwrap();
}

// ============================================================================================
// 6. DDL churn: many create -> backfill -> drop -> cleanup cycles on the SAME (label, prop).
//    Nothing here should grow monotonically: `IndexId`/`Generation` counters advance every cycle,
//    but the physical `prop_index` footprint must return to zero after every cleanup and, with a
//    small `max_index_job_history` cap, `prune_index_job_history` must remove nothing during the
//    first ten cycles and exactly two jobs per cycle afterwards, so the on-disk file plateaus
//    rather than growing linearly with the number of cycles.
// ============================================================================================
#[test]
fn stress_index_ddl_churn_no_leak() {
    // The leak this guards grows with the cycle count, so the cycles stay high and the graph is
    // small.
    const NODES: u64 = 1_000;
    const CYCLES: u64 = 100;
    const EARLY: u64 = 9;
    const MID: u64 = CYCLES / 2 - 1;
    const LATE: u64 = CYCLES - 1;
    // Below NODES, so every backfill and every cleanup spans several committed segments (a scan
    // reports `more` only when an entry lies beyond the batch): resumption at a segment boundary is
    // part of what each cycle exercises.
    const BATCH: u64 = 200;
    const HISTORY_CAP: u32 = 20;
    // Each cycle adds two terminal jobs: cycles 0-9 end at or below the cap and prune nothing;
    // from cycle 10 each cycle ends two over the cap and prunes exactly the two oldest.
    const FIRST_PRUNING_CYCLE: u64 = HISTORY_CAP as u64 / 2;
    let limits = WriteLimits {
        max_index_job_history: HISTORY_CAP,
        ..WriteLimits::default()
    };
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("churn").unwrap());
    let mut owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle_mut();
    datasets::build_wide(db, NODES, 1).unwrap();

    let mut file_at = BTreeMap::new();
    let mut logical_at = BTreeMap::new();
    let mut job_ids = Vec::new();
    let t = Instant::now();
    for cycle in 0..CYCLES {
        let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
        job_ids.push(job.get());
        run_to_completion(db, job, BATCH);
        let footprint_online = db.lifecycle_measurements().unwrap().logical.prop_index;
        assert!(
            footprint_online > 0,
            "cycle {cycle}: a freshly Online index must have entries"
        );

        let job = db.drop_index(LabelId(0), PropKeyId(0)).unwrap();
        job_ids.push(job.get());
        run_to_completion(db, job, BATCH);
        let footprint_after_drop = db.lifecycle_measurements().unwrap().logical.prop_index;
        assert_eq!(
            footprint_after_drop, 0,
            "cycle {cycle}: cleanup must remove every physical entry"
        );

        let removed = db.prune_index_job_history().unwrap();
        let expected_removed = if cycle < FIRST_PRUNING_CYCLE { 0 } else { 2 };
        assert_eq!(
            removed, expected_removed,
            "cycle {cycle}: job-history pruning removed {removed}, expected {expected_removed}"
        );
        if cycle == EARLY || cycle == MID || cycle == LATE {
            db.maintain().unwrap();
            let measured = db.lifecycle_measurements().unwrap();
            file_at.insert(cycle, measured.physical_bytes);
            logical_at.insert(cycle, measured.logical);
        }
    }
    let elapsed = t.elapsed();

    let early = file_at[&EARLY];
    let late = file_at[&LATE];
    eprintln!(
        "\n=== DDL CHURN, {CYCLES} create/backfill/drop/cleanup cycles ===\n\
         wall = {:.2}s -> {:.1} cycles/sec\n\
         on-disk file size: cycle {EARLY} = {early}B, cycle {MID} = {}B, cycle {LATE} = {late}B\n\
         => late/early = {:.2}x (flat is expected -- job-history pruning + full physical cleanup\n\
            every cycle means nothing here should accumulate with cycle count)",
        elapsed.as_secs_f64(),
        CYCLES as f64 / elapsed.as_secs_f64(),
        file_at[&MID],
        late as f64 / early as f64,
    );
    assert!(
        late <= early * 3,
        "file size grew {late}B (from {early}B) over {CYCLES} churn cycles -- looks like a leak"
    );
    assert_eq!(
        db.snapshot_read().unwrap().index_definition(0, 0).unwrap(),
        None
    );
    // The logical space fields measured here must not drift with the cycle count.
    assert_eq!(
        logical_at[&LATE], logical_at[&EARLY],
        "logical space must be identical at cycle {EARLY} and cycle {LATE}"
    );
    // The retained window is exactly the newest `HISTORY_CAP` jobs; every earlier id is gone.
    assert_eq!(job_ids.len() as u64, CYCLES * 2);
    let (pruned, kept) = job_ids.split_at(job_ids.len() - HISTORY_CAP as usize);
    let view = db.snapshot_read().unwrap();
    for id in pruned {
        assert!(
            view.index_job(*id).unwrap().is_none(),
            "job {id} is older than the newest {HISTORY_CAP} and must have been pruned"
        );
    }
    for id in kept {
        assert!(
            view.index_job(*id).unwrap().is_some(),
            "job {id} is among the newest {HISTORY_CAP} and must still be present"
        );
    }
    drop(view);
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}

// ============================================================================================
// 7. Concurrent DDL races: many threads hammer `CREATE`/`DROP INDEX` on the exact same (label,
//    prop) at once. `WriteGate` serializes the commits, so this must resolve to clean, deterministic
//    outcomes -- exactly one winner per transition, everyone else a documented
//    `IndexAlreadyExists`/`IndexNotFound`, never a panic, never `Corrupt`, never a torn catalog row.
// ============================================================================================
#[test]
fn stress_index_concurrent_ddl_races() {
    const THREADS: usize = 8;
    const ITERS: usize = 40;
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ddlrace").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    datasets::build_wide(db, 2_000, 1).unwrap();

    let ok_create = Arc::new(AtomicU64::new(0));
    let already = Arc::new(AtomicU64::new(0));
    let ok_drop = Arc::new(AtomicU64::new(0));
    let notfound = Arc::new(AtomicU64::new(0));
    let unexpected = Arc::new(Mutex::new(Vec::<String>::new()));
    let busy_retries = Arc::new(AtomicU64::new(0));

    let t = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let db = db.clone();
        let ok_create = ok_create.clone();
        let already = already.clone();
        let ok_drop = ok_drop.clone();
        let notfound = notfound.clone();
        let unexpected = unexpected.clone();
        let busy_retries = busy_retries.clone();
        handles.push(thread::spawn(move || {
            for iter in 0..ITERS {
                match db.create_index(LabelId(0), PropKeyId(0)) {
                    Ok(job) => {
                        ok_create.fetch_add(1, Ordering::Relaxed);
                        loop {
                            match segment_retrying_busy(&db, job, 200, &busy_retries) {
                                Ok(SegmentOutcome::Progressed) => continue,
                                Ok(_) => break,
                                Err(e) => {
                                    unexpected
                                        .lock()
                                        .unwrap()
                                        .push(format!("segment(create): {e}"));
                                    break;
                                }
                            }
                        }
                    }
                    Err(StorageError::IndexAlreadyExists { .. }) => {
                        already.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => unexpected.lock().unwrap().push(format!("create: {e}")),
                }
                // No thread drops after its last create, so the race ends with an index.
                if iter + 1 == ITERS {
                    break;
                }
                match db.drop_index(LabelId(0), PropKeyId(0)) {
                    Ok(job) => {
                        ok_drop.fetch_add(1, Ordering::Relaxed);
                        loop {
                            match segment_retrying_busy(&db, job, 200, &busy_retries) {
                                Ok(SegmentOutcome::Progressed) => continue,
                                Ok(_) => break,
                                Err(e) => {
                                    unexpected
                                        .lock()
                                        .unwrap()
                                        .push(format!("segment(drop): {e}"));
                                    break;
                                }
                            }
                        }
                    }
                    Err(StorageError::IndexNotFound { .. }) => {
                        notfound.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => unexpected.lock().unwrap().push(format!("drop: {e}")),
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = t.elapsed();
    let unexpected = unexpected.lock().unwrap();

    eprintln!(
        "\n=== CONCURRENT DDL RACES ({THREADS} threads x {ITERS} iters, same (label,prop)) ===\n\
         wall = {:.2}s -> {:.0} ddl-attempts/sec\n\
         create: {} ok / {} already-exists (raced)\n\
         drop:   {} ok / {} not-found (raced)\n\
         segment attempts refused as busy and retried: {}\n\
         unexpected errors: {}",
        elapsed.as_secs_f64(),
        (THREADS * (ITERS * 2 - 1)) as f64 / elapsed.as_secs_f64(),
        ok_create.load(Ordering::Relaxed),
        already.load(Ordering::Relaxed),
        ok_drop.load(Ordering::Relaxed),
        notfound.load(Ordering::Relaxed),
        busy_retries.load(Ordering::Relaxed),
        unexpected.len(),
    );
    assert!(
        unexpected.is_empty(),
        "unexpected DDL errors under concurrency: {unexpected:?}"
    );
    drop(unexpected);

    // Every transition has one winner: each successful create but the last was dropped once, and
    // the threads did meet each other.
    assert!(already.load(Ordering::Relaxed) > 0, "no create lost a race");
    assert!(notfound.load(Ordering::Relaxed) > 0, "no drop lost a race");
    assert_eq!(
        ok_create.load(Ordering::Relaxed) - ok_drop.load(Ordering::Relaxed),
        1,
        "creates minus drops must be the one index left behind"
    );
    let view = db.snapshot_read().unwrap();
    let (id, gen) = view.index_definition(0, 0).unwrap().expect("an index");
    let row = view.index_catalog(id.get(), gen.get()).unwrap().unwrap();
    assert_eq!(row.state, IndexState::Online);
    let key = IndexKey {
        label: LabelId(0),
        prop: PropKeyId(0),
    };
    let all = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    let seek = prop_seek(&view, key, &all, None).unwrap().expect("Online");
    assert_eq!(
        seek.map(Result::unwrap).count(),
        2_000,
        "the raced build left entries out"
    );
    drop(view);
    db.verify_consistency_for_test().unwrap();

    // settle to a known terminal state, then confirm the race left no dangling mapping/leak.
    match db.drop_index(LabelId(0), PropKeyId(0)) {
        Ok(job) => run_to_completion(db, job, 500),
        Err(StorageError::IndexNotFound { .. }) => {}
        Err(e) => panic!("unexpected final drop error: {e}"),
    }
    for job in db.reclaim_failed_generations().unwrap() {
        run_to_completion(db, job, 500);
    }
    let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
    run_to_completion(db, job, 500);
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}

// ============================================================================================
// 8. Full chaos: a live `IndexScheduler`, a foreground writer thread mutating the exact property
//    being indexed (update/delete/create), a DDL thread flipping CREATE/DROP on that same
//    (label, prop), and reader threads hammering `prop_seek` -- all racing at once for a fixed
//    operation budget. This is `prop_oracle.rs`'s state machine's real-thread counterpart: it can't
//    check per-step parity (too much is concurrently in flight to snapshot a "step"), so after the
//    DDL race it leaves one last index for the scheduler to build while the writer goes on writing,
//    and checks what that index holds against the writer's own model of what should be alive.
// ============================================================================================
#[test]
fn stress_index_scheduler_chaos_under_concurrent_writes() {
    const SEED_NODES: u64 = 2_000;
    const WRITER_OPS: u64 = 2_000;
    const DDL_TOGGLES: u64 = 150;
    const READERS: usize = 3;
    const MIN_ALIVE: usize = 200;
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("chaos").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();

    // Seed: SEED_NODES standalone nodes (no edges -- keeps delete_node unconditional), each
    // carrying LabelId(0)/PropKeyId(0) so every seeded node starts inside the indexed domain.
    let mut model: BTreeMap<u64, Value> = BTreeMap::new();
    {
        let w = db.begin_write().unwrap();
        w.ingest(|b| {
            for i in 0..SEED_NODES {
                let val = Value::Str(format!("seed-{i}"));
                let mut props = Props::new();
                props.insert(PropKeyId(0), val.clone());
                let id = b.create_node(vec![LabelId(0)], props)?;
                model.insert(id.get(), val);
            }
            Ok(())
        })
        .unwrap();
        w.commit().unwrap();
    }

    let scheduler = IndexScheduler::spawn_with_config(
        db.clone(),
        SchedulerConfig {
            batch_size: 64,
            poll_interval: Duration::from_millis(5),
            ..SchedulerConfig::default()
        },
    )
    .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_writer = Arc::new(AtomicBool::new(false));
    let commits = Arc::new(AtomicU64::new(0));
    let online_seeks = Arc::new(AtomicU64::new(0));
    let key = IndexKey {
        label: LabelId(0),
        prop: PropKeyId(0),
    };

    // Writer: the sole mutator of node existence/props, so its local `model` needs no lock -- it
    // is handed back via the JoinHandle. It makes at least `WRITER_OPS` operations and goes on
    // until the last index is online. `commits` counts an operation once it has committed.
    let writer_db = db.clone();
    let (writer_stop, committed) = (stop_writer.clone(), commits.clone());
    let writer = thread::spawn(move || {
        let mut next_id = SEED_NODES;
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        for i in 0u64.. {
            if i >= WRITER_OPS && writer_stop.load(Ordering::Relaxed) {
                break;
            }
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            match rng % 3 {
                0 => {
                    if let Some((&id, _)) = model.iter().nth((rng as usize) % model.len().max(1)) {
                        let val = Value::Str(format!("upd-{i}"));
                        writer_db
                            .set_node_prop(NodeId(id), PropKeyId(0), val.clone())
                            .unwrap();
                        model.insert(id, val);
                        committed.fetch_add(1, Ordering::Release);
                    }
                }
                1 if model.len() > MIN_ALIVE => {
                    if let Some((&id, _)) = model.iter().nth((rng as usize) % model.len()) {
                        writer_db.delete_node(NodeId(id)).unwrap();
                        model.remove(&id);
                        committed.fetch_add(1, Ordering::Release);
                    }
                }
                _ => {
                    let val = Value::Str(format!("new-{i}"));
                    let mut props = Props::new();
                    props.insert(PropKeyId(0), val.clone());
                    let id = writer_db.create_node(vec![LabelId(0)], props).unwrap();
                    assert_eq!(
                        id.get(),
                        next_id,
                        "node ids must stay dense/monotonic under concurrent DDL churn"
                    );
                    next_id += 1;
                    model.insert(id.get(), val);
                    committed.fetch_add(1, Ordering::Release);
                }
            }
        }
        model
    });

    // DDL: repeatedly toggles CREATE/DROP on the exact (label, prop) the writer is mutating. Every
    // 5th toggle is "patient" -- it briefly waits for the generation to actually reach `Online`
    // (or `Failed`) before dropping, so this test also exercises "writer mutates a live Online
    // index while readers seek it" under real concurrency, not just the Building/Dropping edge a
    // pure back-to-back create+drop would otherwise starve forever (a drop this fast always wins
    // the race against a multi-segment backfill -- see the write-up).
    let ddl_db = db.clone();
    let ddl = thread::spawn(move || {
        let mut ok_create = 0u64;
        let mut ok_drop = 0u64;
        let mut patient_saw_online = 0u64;
        for i in 0..DDL_TOGGLES {
            match ddl_db.create_index(LabelId(0), PropKeyId(0)) {
                Ok(_) => ok_create += 1,
                Err(StorageError::IndexAlreadyExists { .. }) => {}
                Err(e) => panic!("unexpected create_index error under chaos: {e}"),
            }
            if i % 5 == 0 {
                for _ in 0..500 {
                    let view = ddl_db.snapshot_read().unwrap();
                    let settled = match view.index_definition(0, 0).unwrap() {
                        Some((id, gen)) => matches!(
                            view.index_catalog(id.get(), gen.get())
                                .unwrap()
                                .map(|r| r.state),
                            Some(IndexState::Online | IndexState::Failed)
                        ),
                        None => true, // already superseded/withdrawn
                    };
                    drop(view);
                    if settled {
                        patient_saw_online += 1;
                        break;
                    }
                    thread::sleep(Duration::from_millis(2));
                }
            }
            match ddl_db.drop_index(LabelId(0), PropKeyId(0)) {
                Ok(_) => ok_drop += 1,
                Err(StorageError::IndexNotFound { .. }) => {}
                Err(e) => panic!("unexpected drop_index error under chaos: {e}"),
            }
        }
        (ok_create, ok_drop, patient_saw_online)
    });

    // Readers: only assert the seek API itself never errors/panics under this churn -- no
    // per-step parity check is attempted (too much is concurrently in flight to snapshot a "step").
    let mut readers = Vec::new();
    for _ in 0..READERS {
        let db = db.clone();
        let stop = stop.clone();
        let online_seeks = online_seeks.clone();
        readers.push(thread::spawn(move || {
            let mut seen_online = 0u64;
            let mut seen_offline = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let view = db.snapshot_read().unwrap();
                match prop_seek(
                    &view,
                    key,
                    &Predicate::Eq(Value::Str("seed-0".to_string())),
                    None,
                )
                .unwrap()
                {
                    Some(seek) => {
                        for item in seek {
                            item.unwrap();
                        }
                        seen_online += 1;
                        online_seeks.fetch_add(1, Ordering::Relaxed);
                    }
                    None => seen_offline += 1,
                }
            }
            (seen_online, seen_offline)
        }));
    }

    let t = Instant::now();
    let (ddl_ok_create, ddl_ok_drop, ddl_patient_saw_online) = ddl.join().unwrap();
    // One more index, left in place: the scheduler backfills it while the writer goes on writing,
    // and what those two made of it is what is compared below. A write is known to fall inside the
    // backfill when two more are counted while the row is still `Building` at a later watermark; a
    // backfill that ended first is dropped and built again.
    let building_by = Instant::now() + Duration::from_secs(60);
    let mut builds = 0;
    loop {
        builds += 1;
        assert!(builds <= 10, "no write fell inside a backfill");
        db.create_index(LabelId(0), PropKeyId(0)).unwrap();
        let mut first = None;
        let mut raced = false;
        loop {
            let committed = commits.load(Ordering::Acquire);
            let view = db.snapshot_read().unwrap();
            let (id, generation) = view.index_definition(0, 0).unwrap().unwrap();
            let row = view.index_catalog(id.get(), generation.get()).unwrap();
            drop(view);
            let row = row.expect("the last index has a catalog row");
            match row.state {
                IndexState::Online => break,
                IndexState::Building => {}
                state => panic!("the last index is {state:?}: {:?}", scheduler.failures()),
            }
            match (row.watermark, first) {
                (Some(mark), None) => first = Some((mark, commits.load(Ordering::Acquire))),
                (Some(mark), Some((earlier, base))) => {
                    raced |= mark > earlier && committed >= base + 2;
                }
                (None, _) => {}
            }
            assert!(
                Instant::now() < building_by,
                "not online: {:?}",
                scheduler.failures()
            );
            thread::sleep(Duration::from_millis(1));
        }
        if raced {
            break;
        }
        db.drop_index(LabelId(0), PropKeyId(0)).unwrap();
    }
    let seeks_before = online_seeks.load(Ordering::Relaxed);
    let waiting = Instant::now();
    while online_seeks.load(Ordering::Relaxed) == seeks_before {
        assert!(
            waiting.elapsed() < Duration::from_secs(30),
            "no seek met the online index: {:?}",
            scheduler.failures()
        );
        thread::yield_now();
    }
    stop_writer.store(true, Ordering::Relaxed);
    let model = writer.join().unwrap();
    let chaos_wall = t.elapsed();
    stop.store(true, Ordering::Relaxed);
    let mut total_online = 0u64;
    let mut total_offline = 0u64;
    for r in readers {
        let (online, offline) = r.join().unwrap();
        total_online += online;
        total_offline += offline;
    }

    scheduler.close();

    let model_ids: BTreeSet<u64> = model.keys().copied().collect();
    let every_value = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    let indexed_ids = || -> BTreeSet<u64> {
        let view = db.snapshot_read().unwrap();
        let seek = prop_seek(&view, key, &every_value, None)
            .unwrap()
            .expect("the index is online");
        seek.map(|r| r.unwrap().get()).collect()
    };
    // The index as the writer and the scheduler left it, before anything is dropped.
    assert_eq!(
        indexed_ids(),
        model_ids,
        "the index built under writes must match the writer's final model"
    );
    db.verify_consistency_for_test().unwrap();

    // A second check: an index built again with nothing writing holds the same nodes.
    match db.drop_index(LabelId(0), PropKeyId(0)) {
        Ok(job) => run_to_completion(db, job, 500),
        Err(e) => panic!("unexpected settle-phase drop error: {e}"),
    }
    for job in db.reclaim_failed_generations().unwrap() {
        run_to_completion(db, job, 500);
    }
    let job = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
    run_to_completion(db, job, 500);

    let seek_ids = indexed_ids();
    let view = db.snapshot_read().unwrap();

    eprintln!(
        "\n=== SCHEDULER CHAOS ({} writer commits, {DDL_TOGGLES} ddl toggles, {READERS} readers) ===\n\
         chaos wall   = {:.2}s\n\
         ddl: {ddl_ok_create} creates landed / {ddl_ok_drop} drops landed (rest raced into the\n\
              expected already-exists/not-found error) | {ddl_patient_saw_online}/{} patient\n\
              waits actually observed Online/Failed before dropping\n\
         reader seeks: {total_online} while Online / {total_offline} while not, 0 errors\n\
         final alive nodes (writer's model) = {}\n\
         rebuilt index contents (fresh seek) = {}",
        commits.load(Ordering::Relaxed),
        chaos_wall.as_secs_f64(),
        DDL_TOGGLES.div_ceil(5),
        model.len(),
        seek_ids.len(),
    );

    assert_eq!(
        seek_ids, model_ids,
        "the rebuilt index must exactly match the writer's final model"
    );
    for (&id, val) in model.iter().take(25) {
        let s = prop_seek(&view, key, &Predicate::Eq(val.clone()), None)
            .unwrap()
            .unwrap();
        let ids: BTreeSet<u64> = s.map(|r| r.unwrap().get()).collect();
        assert!(
            ids.contains(&id),
            "node {id} with value {val:?} must be found by Eq after chaos"
        );
    }
    db.verify_consistency_for_test().unwrap();
    drop(view);
    owned.close().unwrap();
}
