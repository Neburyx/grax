//! Phase-3 wall-clock benches (criterion) for the property-index seek path (perf-contract, P0A gate:
//! "seek latency on the P0A datasets"). **Wall-clock is
//! device-sensitive** — same caveat as
//! `phase1_perf.rs`: indicative only on this dev host, authoritative on the pinned NVMe bench host
//! (ADR-020). Run with `cargo bench -p grax-storage -- --save-baseline p3` to track regressions.
//! Index write-amplification (the other half of this P0A gate) is the host-independent
//! `tests/space_amp.rs::space_amplification_property_index` instead of a wall-clock bench — it has
//! pass/fail assertions, which a criterion bench (timing-only) cannot express.
//!
//! - `eq_seek`     → point lookup through `Predicate::Eq` against a fully `Online` generation
//! - `range_seek`  → a bounded sub-range through `Predicate::Range`
//! - `prefix_seek` → `STARTS WITH` through `Predicate::Prefix`
//!
//! The output names no storage engine and is not for comparisons or published figures.

use criterion::{criterion_group, criterion_main, Criterion};
use grax_core::{LabelId, PropKeyId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{Database, SegmentOutcome};
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};
use std::hint::black_box;
use std::ops::Bound;

const N: u64 = 50_000;
const LABEL: LabelId = LabelId(0);
const PROP: PropKeyId = PropKeyId(0);

/// A `build_wide` dataset (every node has `LABEL`/`PROP` = `"val-{i}-0"`) with `(LABEL, PROP)`
/// backfilled all the way to `Online`.
fn seeded_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    datasets::build_wide(db, N, 3).unwrap();
    let job_id = db.create_index(LABEL, PROP).unwrap();
    loop {
        match db.run_index_job_segment(job_id, 5_000).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("a job just discovered fresh must never be a no-op"),
        }
    }
    owned
}

fn key() -> IndexKey {
    IndexKey {
        label: LABEL,
        prop: PROP,
    }
}

fn eq_seek(c: &mut Criterion) {
    let owned = seeded_db("eq");
    let target = Value::Str(format!("val-{}-0", N / 2));
    {
        let db = owned.handle();
        c.bench_function("prop_seek_eq", |b| {
            b.iter(|| {
                let view = db.snapshot_read().unwrap();
                let seek = prop_seek(
                    &view,
                    key(),
                    &Predicate::Eq(black_box(target.clone())),
                    None,
                )
                .unwrap()
                .unwrap();
                let mut n = 0u64;
                for item in seek {
                    let _ = black_box(item.unwrap());
                    n += 1;
                }
                black_box(n)
            });
        });
    }
    owned.close().unwrap();
}

fn range_seek(c: &mut Criterion) {
    let owned = seeded_db("range");
    let lo = Bound::Included(Value::Str("val-1".to_string()));
    let hi = Bound::Excluded(Value::Str("val-2".to_string()));
    {
        let db = owned.handle();
        c.bench_function("prop_seek_range", |b| {
            b.iter(|| {
                let view = db.snapshot_read().unwrap();
                let seek = prop_seek(
                    &view,
                    key(),
                    &Predicate::Range {
                        lo: black_box(lo.clone()),
                        hi: black_box(hi.clone()),
                    },
                    None,
                )
                .unwrap()
                .unwrap();
                let mut n = 0u64;
                for item in seek {
                    let _ = black_box(item.unwrap());
                    n += 1;
                }
                black_box(n)
            });
        });
    }
    owned.close().unwrap();
}

fn prefix_seek(c: &mut Criterion) {
    let owned = seeded_db("prefix");
    {
        let db = owned.handle();
        c.bench_function("prop_seek_prefix", |b| {
            b.iter(|| {
                let view = db.snapshot_read().unwrap();
                let seek = prop_seek(
                    &view,
                    key(),
                    &Predicate::Prefix(black_box("val-1".to_string())),
                    None,
                )
                .unwrap()
                .unwrap();
                let mut n = 0u64;
                for item in seek {
                    let _ = black_box(item.unwrap());
                    n += 1;
                }
                black_box(n)
            });
        });
    }
    owned.close().unwrap();
}

criterion_group!(benches, eq_seek, range_seek, prefix_seek);
criterion_main!(benches);
