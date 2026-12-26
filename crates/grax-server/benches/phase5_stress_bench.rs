//! Phase 5 server-layer stress/throughput benchmark (`grax-server`, `[[bench]] name =
//! "phase5_stress_bench"`), companion to the correctness-only stress tests in
//! `src/stress_server.rs` (22h-s11) and their full-scale siblings in the same file. Those tests
//! answer "is the admission boundary exactly where it should be?" (pass/fail). This bench answers
//! "how fast is the server under concurrent load at that boundary?" (a number).
//!
//! **Run with `cargo bench -p grax-server --bench phase5_stress_bench`** (add
//! `-- --save-baseline <name>` to track regressions). **Wall-clock is device-sensitive** — same
//! disclaimer as every other bench in this workspace (`grax-storage/benches/phase1_perf.rs`,
//! `grax-core/benches/smoke.rs`): numbers from a developer laptop are *indicative only*, not an
//! authoritative pass/fail floor.
//!
//! **Architecture-independent by construction**: uses only the PUBLIC `grax_server`/`grax` API
//! (`ExecutionService::start`/`execute_write`/`execute_read`, `grax_server::shutdown`), the same
//! surface `tests/phase5_gate.rs` uses — no `#[cfg(test)]` hooks, no platform-conditional code, no
//! SIMD/inline-asm. Nothing here assumes a particular pointer width, endianness, or CPU feature
//! set, so it builds and runs identically on `x86_64` (verified via `cargo check --target
//! x86_64-apple-darwin`, build-only — this dev host has no x86_64 hardware to execute on) as it
//! does on this host's `aarch64-apple-darwin`.
//!
//! Uses a **current-thread** Tokio runtime, exactly like every production `grax-server` caller
//! (`rt-multi-thread` is forbidden workspace-wide — see `CLAUDE.md`/ADR). Real OS-level
//! concurrency during a bench iteration does NOT come from the runtime flavor: reads run on
//! Tokio's `spawn_blocking` pool (a separate OS thread per in-flight read, up to
//! `max_read_concurrency`), while writes run on the single dedicated `grax-writer` OS thread
//! (Phase 5 Slice 11) — a distinct, non-pooled thread `ExecutionService::start` spawns once, not a
//! `spawn_blocking` task. See `writer_lane_throughput_by_queue_depth`'s own doc for what this
//! second fact does (and does not) imply about the measured numbers.
//!
//! `writer_lane_throughput_by_queue_depth` deliberately does NOT claim parallel *commit*
//! throughput scaling: the writer lane is architecturally ONE dedicated writer thread (Phase 5
//! Slice 11), so *commit parallelism* does not scale with queue depth — commits always serialize
//! through that single thread. This is narrower than claiming depth can never affect measured
//! throughput at all: more queued concurrency can still improve writer THREAD UTILIZATION (less
//! idle time between commits waiting for the next submission to arrive) up to the point of
//! saturation, so a flat result across depths is a property of THIS measurement on THIS host, not
//! a universal architectural guarantee — see Verification in the story doc for what was actually
//! observed here. What this measures is submission + bounded-queue + serialized-drive overhead
//! under concurrent offer load at each depth — a distinct number from
//! `grax-storage/benches/phase1_perf.rs::ingest_edges`'s single-caller commit-latency figure.
//! `read_executor_throughput_by_concurrency` DOES exercise real parallel driving (each read holds
//! its own execution permit and runs on its own blocking-pool thread), so throughput is expected
//! to scale with concurrency up to the host's own hardware/backend limits.
//!
//! The output names no storage engine and is not for comparisons or published figures.

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use grax::Database;
use grax_core::{PropMap, Value};
use grax_server::{ExecutionService, ServerConfig};
use grax_testkit::{
    OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
    TemporaryDatabaseTarget,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct TemporaryPath {
    path: std::path::PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Clone for TemporaryPath {
    fn clone(&self) -> Self {
        Self {
            path: self.path.clone(),
            cleanup: self.cleanup.clone(),
        }
    }
}

impl std::ops::Deref for TemporaryPath {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

struct TempPath(TemporaryPath);

impl Drop for TempPath {
    fn drop(&mut self) {
        let result = self.0.cleanup.checked_cleanup();
        if !std::thread::panicking() {
            result.expect("clean up temporary benchmark database");
        }
    }
}

/// Reserve a fresh target locally rather than importing `src/stress_server.rs`'s private helper
/// (this bench is a separate crate target), matching the repository's per-target-independence
/// convention.
fn tmp_path(tag: &str) -> TemporaryPath {
    // `env::temp_dir()` is `tmpfs` (RAM-backed) on some hosts, where `fsync` never reaches durable
    // media — this silently invalidates `writer_lane_throughput_by_queue_depth`'s fsync-bound numbers
    // (ADR-077). Point `TMPDIR` at a real filesystem before collecting comparable measurements.
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("phase5-stress-bench-{tag}"))
            .expect("reserve temporary benchmark database"),
    );
    let path = cleanup.path().expect("reserved path remains available");
    TemporaryPath { path, cleanup }
}

struct TemporaryDatabase<H>(OwnedTemporaryDatabase<H>);

impl<H> TemporaryDatabase<H> {
    fn create<E>(
        path: &TemporaryPath,
        constructor: impl FnOnce(&std::path::Path) -> Result<H, E>,
    ) -> Result<Self, TemporaryConstructionError<E>> {
        OwnedTemporaryDatabase::create(&path.cleanup, constructor).map(Self)
    }
}

impl<H> std::ops::Deref for TemporaryDatabase<H> {
    type Target = H;

    fn deref(&self) -> &Self::Target {
        self.0.handle()
    }
}

fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a current-thread bench runtime")
}

fn writer_cfg(max_write_queue_depth: usize) -> ServerConfig {
    let defaults = ServerConfig::default();
    ServerConfig {
        max_write_queue_depth,
        // A batch larger than the queue is refused.
        max_write_batch_size: defaults.max_write_batch_size.min(max_write_queue_depth),
        ..defaults
    }
}

fn read_cfg(max_read_concurrency: usize) -> ServerConfig {
    ServerConfig {
        max_read_concurrency,
        max_inflight_reads: max_read_concurrency * 8,
        min_per_query_budget: 4096,
        ..ServerConfig::default()
    }
}

fn seed(db: &Database) {
    let w = db.storage().begin_write().expect("begin seed write");
    let person = w.intern_label("Person").expect("intern label");
    let name = w.intern_propkey("name").expect("intern propkey");
    w.create_node(vec![person], {
        let mut m = PropMap::new();
        m.insert(name, Value::Str("Ada".to_owned()));
        m
    })
    .expect("create seed node");
    w.commit().expect("commit seed");
}

/// Writer-lane throughput under `depth` concurrently OFFERED writes, at queue depths 1, 4, 16, 64.
/// See the module doc for why this measures submission/serialization overhead, not parallel
/// commit throughput (architecturally impossible — one dedicated writer thread).
fn writer_lane_throughput_by_queue_depth(c: &mut Criterion) {
    let mut group = c.benchmark_group("writer_lane_throughput");
    // Real fsync'd commits are slow relative to Criterion's default 100-sample target; a smaller
    // sample count keeps a full `cargo bench` run tractable without weakening the measurement
    // (each sample still averages over many concurrently offered writes via `iter_custom`).
    group.sample_size(10);
    for depth in [1usize, 4, 16, 64] {
        group.throughput(Throughput::Elements(depth as u64));
        group.bench_with_input(
            BenchmarkId::new("queue_depth", depth),
            &depth,
            |b, &depth| {
                let rt = current_thread_runtime();
                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;
                    for _ in 0..iters {
                        let path = tmp_path("writer-throughput");
                        let _guard = TempPath(path.clone());
                        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
                            .expect("create bench db");
                        let service = ExecutionService::start(db.clone(), writer_cfg(depth))
                            .expect("start bench service");

                        let start = Instant::now();
                        rt.block_on(async {
                            let mut set = tokio::task::JoinSet::new();
                            for i in 0..depth {
                                let svc = Arc::clone(&service);
                                set.spawn(async move {
                                    svc.execute_write(format!("CREATE (:W{i})"), HashMap::new())
                                        .await
                                });
                            }
                            while let Some(joined) = set.join_next().await {
                                joined
                                    .expect("bench write task did not panic")
                                    .expect("bench write commits");
                            }
                        });
                        total += start.elapsed();
                        let _ = rt.block_on(grax_server::shutdown(service));
                        drop(db);
                    }
                    total
                });
            },
        );
    }
    group.finish();
}

/// Read-executor throughput under `concurrency` concurrently launched reads (each driven to
/// completion), at concurrency 1, 2, 4, 8, 16. Unlike the writer benchmark, this DOES exercise real
/// parallel driving (each read holds its own execution permit on its own blocking-pool thread),
/// so throughput is expected to scale with concurrency up to the host's own limits.
fn read_executor_throughput_by_concurrency(c: &mut Criterion) {
    let mut group = c.benchmark_group("read_executor_throughput");
    group.sample_size(20);
    for concurrency in [1usize, 2, 4, 8, 16] {
        group.throughput(Throughput::Elements(concurrency as u64));
        group.bench_with_input(
            BenchmarkId::new("concurrency", concurrency),
            &concurrency,
            |b, &concurrency| {
                let rt = current_thread_runtime();
                let path = tmp_path("read-throughput");
                let _guard = TempPath(path.clone());
                let db = TemporaryDatabase::create(&path, |path| Database::create(path))
                    .expect("create bench db");
                seed(&db);
                let service = ExecutionService::start(db.clone(), read_cfg(concurrency))
                    .expect("start bench service");

                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        rt.block_on(async {
                            let mut set = tokio::task::JoinSet::new();
                            for _ in 0..concurrency {
                                let svc = Arc::clone(&service);
                                set.spawn(async move {
                                    let mut handle = svc
                                        .execute_read(
                                            "MATCH (p:Person) RETURN p.name".into(),
                                            HashMap::new(),
                                        )
                                        .await
                                        .expect("bench read starts");
                                    while handle
                                        .next_batch()
                                        .await
                                        .expect("bench read drains cleanly")
                                        .is_some()
                                    {}
                                });
                            }
                            while let Some(joined) = set.join_next().await {
                                joined.expect("bench read task did not panic");
                            }
                        });
                        total += start.elapsed();
                    }
                    total
                });
                let _ = rt.block_on(grax_server::shutdown(service));
                drop(db);
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    writer_lane_throughput_by_queue_depth,
    read_executor_throughput_by_concurrency
);
criterion_main!(benches);
