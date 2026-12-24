//! P0C smoke benchmark (criterion). Exercises the comparison hot path so the bench harness is
//! wired from day one; real micro/macro benches land per phase on the dedicated bench host.
//!
//! The output names no storage engine and is not for comparisons or published figures.

use criterion::{criterion_group, criterion_main, Criterion};
use grax_core::cmp;
use grax_core::Value;
use std::hint::black_box;

fn bench_total_cmp(c: &mut Criterion) {
    let a = Value::Int(9_007_199_254_740_993);
    let b = Value::Float(9_007_199_254_740_992.0);
    c.bench_function("total_cmp_int_float_boundary", |bch| {
        bch.iter(|| cmp::total_cmp(black_box(&a), black_box(&b)))
    });
}

criterion_group!(benches, bench_total_cmp);
criterion_main!(benches);
