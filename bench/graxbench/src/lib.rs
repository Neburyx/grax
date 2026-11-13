//! Shared benchmark definitions for the Grax vs Neo4j comparison.
//!
//! Everything about the generated dataset lives here so the Neo4j CSV writer and the Grax loader
//! are provably driven by ONE spec: the same `(key, name, age, country)` node tuples and the same
//! `(src, dst, weight)` edge triples, in the same order. A benchmark whose two engines hold
//! different data measures nothing, so this is the single most important file in the harness.
//!
//! The workload key sequences are also defined here (`query_keys`) and re-implemented byte-for-byte
//! in `bench/py/graxbench_spec.py`; `parity` mode cross-checks the two implementations agree.
#![forbid(unsafe_code)]

mod load;
pub use load::{
    build_index, create_db, intern, load_bulk, load_edges_batch, load_limits, load_nodes_batch,
    load_nodes_stmt, node_ids_by_key, open_db, Budget, Dict, Discard, EdgeOrder, LoadTimings,
};

pub mod diff;

use std::time::Duration;

/// Reset one closed benchmark-owned database from a distinct closed base database.
///
/// This is a selected lifecycle operation, not an online snapshot or checkpoint: callers must
/// close both database owners before entry and must keep the reset outside measurement windows.
pub fn reset_closed_database(
    base: impl AsRef<std::path::Path>,
    work: impl AsRef<std::path::Path>,
) -> Result<(), grax_storage::StorageError> {
    let base = base.as_ref();
    let work = work.as_ref();
    if canonical_target_identity(base)? == canonical_target_identity(work)? {
        return Err(grax_storage::StorageError::Io(format!(
            "benchmark base and work database must be distinct: {}",
            base.display()
        )));
    }
    grax_storage::destroy_database(work)?;
    grax_storage::copy_database(base, work)
}

fn canonical_target_identity(
    path: &std::path::Path,
) -> Result<std::path::PathBuf, grax_storage::StorageError> {
    if let Ok(canonical) = path.canonicalize() {
        return Ok(canonical);
    }
    let parent = path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let name = path.file_name().ok_or_else(|| {
        grax_storage::StorageError::Io(format!(
            "database path has no final name: {}",
            path.display()
        ))
    })?;
    let parent = parent.canonicalize().map_err(|error| {
        grax_storage::StorageError::Io(format!("canonicalize {}: {error}", parent.display()))
    })?;
    Ok(parent.join(name))
}

/// Producer-reported coordinates for one structured report measurement.
#[derive(Debug, Clone, serde::Serialize)]
pub struct EmittedTuple {
    pub engine: String,
    pub transport: String,
    pub leg: Option<String>,
    pub workload: Option<String>,
    pub dialect: Option<String>,
    pub concurrency: Option<usize>,
    pub batch_size: Option<usize>,
}

/// One metric value bound to its complete report identity and provenance.
#[derive(Debug, Clone, serde::Serialize)]
pub struct EmittedRow {
    pub cell_id: String,
    pub tuple: EmittedTuple,
    pub qualifiers: serde_json::Value,
    pub metric_id: String,
    pub value: serde_json::Value,
    pub provenance: serde_json::Value,
}

/// The 20-value country domain — a deliberately low-cardinality string property, so a
/// `country = 'X'` filter selects ~5% of the graph; see `cap.a3.index_seek.pushed_where`.
pub const COUNTRIES: [&str; 20] = [
    "US", "CA", "MX", "BR", "AR", "GB", "FR", "DE", "ES", "IT", "SE", "PL", "IN", "CN", "JP", "KR",
    "AU", "NZ", "ZA", "NG",
];

/// Frozen R16 relationship-create generator inputs.
pub const R16_SEED: u64 = 0x5EED_0000_0000_0016;
pub const R16_ROWS: usize = 1_000;
pub const R16_SOURCE_START: u64 = 101_000_000;
pub const R16_DESTINATION_START: u64 = 101_001_000;

/// One untimed R16 anchor record. The fields deliberately match the ordinary `Person` schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct R16Anchor {
    pub key: u64,
    pub name: String,
    pub age: i64,
    pub country: &'static str,
}

/// One row supplied to the frozen timed R16 statement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct R16RelationshipRow {
    pub source: u64,
    pub destination: u64,
    pub weight: i64,
}

/// The dataset shape. `nodes * edges_per_node` edges are generated.
#[derive(Clone, Copy, Debug)]
pub struct Spec {
    pub nodes: u64,
    pub edges_per_node: u64,
    pub seed: u64,
}

impl Spec {
    /// The headline dataset: 10M nodes, 40M edges.
    pub const FULL: Spec = Spec {
        nodes: 10_000_000,
        edges_per_node: 4,
        seed: 0x5EED_1234_5678_9ABC,
    };
    pub fn edges(&self) -> u64 {
        self.nodes * self.edges_per_node
    }
    /// A scaled-down pilot with the SAME generator, used to calibrate on-disk footprint.
    pub fn scaled(nodes: u64) -> Spec {
        Spec {
            nodes,
            ..Spec::FULL
        }
    }

    /// An explicit `(nodes, edges_per_node)` shape. `edge_dst` keeps its "all but the last edge are
    /// uniform, the last is skewed toward low keys" rule at any out-degree, so the degree skew that
    /// gives the benchmark its supernodes survives a change of shape.
    pub fn new(nodes: u64, edges_per_node: u64) -> Spec {
        Spec {
            nodes,
            edges_per_node,
            seed: Spec::FULL.seed,
        }
    }
}

/// SplitMix64 finalizer — the whole harness's only randomness source, so Rust and Python agree
/// exactly (Python re-implements this with explicit `& MASK64` masking).
#[inline]
pub fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A domain-separated hash of two coordinates: `domain` keeps the age/country/target/weight streams
/// independent, so changing one property's derivation never perturbs another's.
#[inline]
pub fn hash2(seed: u64, domain: u64, a: u64) -> u64 {
    splitmix64(seed ^ domain ^ splitmix64(a))
}

/// Node `i`'s `name` property: `"p<i>"`.
#[inline]
pub fn node_name(i: u64) -> String {
    format!("p{i}")
}

/// Node `i`'s `age` property: uniform in `18..=80`.
#[inline]
pub fn node_age(seed: u64, i: u64) -> i64 {
    18 + (hash2(seed, 0xA1, i) % 63) as i64
}

/// Node `i`'s `country` property, uniform over [`COUNTRIES`].
#[inline]
pub fn node_country(seed: u64, i: u64) -> &'static str {
    COUNTRIES[(hash2(seed, 0xC0, i) % COUNTRIES.len() as u64) as usize]
}

/// The destination of node `i`'s `j`-th out-edge.
///
/// Edges `0..edges_per_node-1` are uniform over the whole key space; the LAST edge of every node is
/// drawn from a squared distribution (`floor(u^2 * n)`), which biases it toward low keys and so
/// manufactures a realistic degree skew: `P(dst < k) = sqrt(k/n)`, giving key 0 an in-degree of
/// roughly `nodes / sqrt(nodes)` and a long hub tail. A purely uniform graph would have no
/// supernodes at all and would hide exactly the adjacency behaviour worth comparing.
///
/// A self-loop is deflected to `(dst + 1) % n` rather than resampled, so the mapping stays a pure
/// closed form (no loops) and is trivially identical in Python.
#[inline]
pub fn edge_dst(spec: &Spec, i: u64, j: u64) -> u64 {
    let n = spec.nodes;
    let raw = if j + 1 < spec.edges_per_node {
        hash2(spec.seed, 0xE0 ^ j, i) % n
    } else {
        // 53-bit uniform mantissa -> u in [0,1) -> u*u biases toward 0.
        let u = ((hash2(spec.seed, 0xF0, i) >> 11) as f64) / ((1u64 << 53) as f64);
        let scaled = (u * u * n as f64) as u64;
        scaled.min(n - 1)
    };
    if raw == i {
        (raw + 1) % n
    } else {
        raw
    }
}

/// Edge `(i, j)`'s `weight` property: `1..=100`.
#[inline]
pub fn edge_weight(seed: u64, i: u64, j: u64) -> i64 {
    1 + (hash2(seed, 0x77, i.wrapping_mul(31).wrapping_add(j)) % 100) as i64
}

/// The `count` node keys a workload probes, in order. Deterministic and engine-independent, so
/// every engine is asked about exactly the same nodes in exactly the same sequence — the load is
/// identical, not merely statistically similar.
pub fn query_keys(spec: &Spec, stream: u64, count: usize) -> Vec<u64> {
    (0..count as u64)
        .map(|t| hash2(spec.seed, 0x9000 ^ stream, t) % spec.nodes)
        .collect()
}

/// The exact 2,000 R16 anchors, sources first and destinations second.
pub fn r16_anchors() -> Vec<R16Anchor> {
    (0..R16_ROWS as u64)
        .map(|offset| R16_SOURCE_START + offset)
        .chain((0..R16_ROWS as u64).map(|offset| R16_DESTINATION_START + offset))
        .map(|key| R16Anchor {
            key,
            name: node_name(key),
            age: node_age(R16_SEED, key),
            country: node_country(R16_SEED, key),
        })
        .collect()
}

/// The frozen prefix of R16 relationship rows. Production callers require [`R16_ROWS`]; accepting a
/// bounded prefix here keeps cross-language generator tests small and auditable without inventing a
/// second formula.
pub fn r16_relationship_rows(count: usize) -> Vec<R16RelationshipRow> {
    assert!(count <= R16_ROWS, "R16 row count exceeds the frozen sample");
    (0..count as u64)
        .map(|offset| {
            let source = R16_SOURCE_START + offset;
            R16RelationshipRow {
                source,
                destination: R16_DESTINATION_START + offset,
                weight: edge_weight(R16_SEED, source, 0),
            }
        })
        .collect()
}

/// Latency summary for one workload leg. Percentiles come from the full sorted sample (no
/// interpolation, nearest-rank), which is what a p99 claim should mean at these sample sizes.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Stats {
    pub ops: usize,
    pub wall_secs: f64,
    pub ops_per_sec: f64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    pub rows_total: u64,
}

impl Stats {
    pub fn from_samples(mut samples: Vec<Duration>, wall: Duration, rows_total: u64) -> Stats {
        assert!(!samples.is_empty(), "no samples");
        samples.sort_unstable();
        let ms = |d: Duration| d.as_secs_f64() * 1000.0;
        let nth = |q: f64| {
            let idx = ((samples.len() as f64 - 1.0) * q).round() as usize;
            ms(samples[idx])
        };
        let total: f64 = samples.iter().map(|d| d.as_secs_f64()).sum();
        Stats {
            ops: samples.len(),
            wall_secs: wall.as_secs_f64(),
            ops_per_sec: samples.len() as f64 / wall.as_secs_f64(),
            mean_ms: total / samples.len() as f64 * 1000.0,
            p50_ms: nth(0.50),
            p90_ms: nth(0.90),
            p99_ms: nth(0.99),
            max_ms: ms(*samples.last().unwrap()),
            rows_total,
        }
    }

    /// Bind this already-computed summary to the fixed eight-metric structured report contract.
    pub fn emitted_rows(
        &self,
        cell_id: &str,
        tuple: EmittedTuple,
        qualifiers: serde_json::Value,
        provenance: &serde_json::Value,
    ) -> Result<Vec<EmittedRow>, String> {
        if self.ops == 0 {
            return Err("structured report sample is empty".to_owned());
        }
        let mut bound = provenance.clone();
        let object = bound
            .as_object_mut()
            .ok_or_else(|| "structured report provenance is not an object".to_owned())?;
        if object
            .insert("sample_ops".to_owned(), self.ops.into())
            .is_some()
        {
            return Err("structured report provenance already contains sample_ops".to_owned());
        }
        let metrics = [
            ("metric.ops_per_sec", serde_json::json!(self.ops_per_sec)),
            ("metric.mean_ms", serde_json::json!(self.mean_ms)),
            ("metric.p50_ms", serde_json::json!(self.p50_ms)),
            ("metric.p90_ms", serde_json::json!(self.p90_ms)),
            ("metric.p99_ms", serde_json::json!(self.p99_ms)),
            ("metric.max_ms", serde_json::json!(self.max_ms)),
            ("metric.rows_total", serde_json::json!(self.rows_total)),
            ("metric.wall_secs", serde_json::json!(self.wall_secs)),
        ];
        if metrics.iter().any(|(_, value)| {
            value
                .as_f64()
                .is_none_or(|number| !number.is_finite() || number <= 0.0)
        }) {
            return Err("structured report metric is not finite and positive".to_owned());
        }
        Ok(metrics
            .into_iter()
            .map(|(metric_id, value)| EmittedRow {
                cell_id: cell_id.to_owned(),
                tuple: tuple.clone(),
                qualifiers: qualifiers.clone(),
                metric_id: metric_id.to_owned(),
                value,
                provenance: bound.clone(),
            })
            .collect())
    }
}

/// One phase boundary's write counters, for the write-amplification measurement that
/// `docs/imdb-benchmark-findings.md` §8.4 names as the gate before any structural write-path work.
/// The open question it settles: is the edge phase's decay copy-on-write page-rewrite *volume*
/// (physical >> logical, IO-bound) or CPU/allocation (physical ~= logical)? Those two have
/// completely different remedies and are indistinguishable from a throughput curve alone.
#[derive(Debug, Clone, Copy)]
pub struct WriteCounters {
    /// `/proc/self/io` `write_bytes` -- bytes this process caused to be sent to the storage layer.
    /// Per-process, so unaffected by anything else running on the host.
    pub process_write_bytes: u64,
    /// Device-level sectors written for the volume backing the database, from `/proc/diskstats`.
    /// Cross-checks the per-process figure and catches writeback this process is not charged for.
    pub device_write_bytes: u64,
    /// Aggregate physical bytes of the selected database target (one file or a directory tree), so
    /// amplification can be quoted against durable bytes added rather than a modelled estimate.
    pub db_bytes: u64,
}

/// Reads the physical-write counters, failing closed rather than reporting a fake zero.
///
/// An unavailable or unparseable counter source (both `/proc` paths are Linux-only, and the
/// database path must already exist) is a distinct outcome from a genuine zero-byte observation.
/// Collapsing the two used to read as an infinite improvement on a host that simply couldn't
/// produce the counter at all (07-benchmark-plan.md §1.4a) — every caller must refuse to publish
/// a write-amplification result built from an `Err` here.
pub fn read_counters(db_path: &str, device: &str) -> Result<WriteCounters, String> {
    let process_write_bytes = std::fs::read_to_string("/proc/self/io")
        .map_err(|e| {
            format!("process write-bytes counter unavailable: cannot read /proc/self/io: {e}")
        })
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("write_bytes:")?.trim().parse::<u64>().ok())
                .ok_or_else(|| {
                    "process write-bytes counter unavailable: /proc/self/io has no parseable \
                     write_bytes line"
                        .to_owned()
                })
        })?;
    // /proc/diskstats field 10 (1-based) is sectors written; sectors are 512 B by kernel
    // convention for this interface regardless of the device's physical block size.
    let device_sectors = std::fs::read_to_string("/proc/diskstats")
        .map_err(|e| {
            format!("device write-bytes counter unavailable: cannot read /proc/diskstats: {e}")
        })
        .and_then(|s| {
            s.lines()
                .find_map(|l| {
                    let f: Vec<&str> = l.split_whitespace().collect();
                    (f.len() > 9 && f[2] == device).then(|| f[9].parse::<u64>().ok())?
                })
                .ok_or_else(|| {
                    format!(
                        "device write-bytes counter unavailable: no /proc/diskstats entry for \
                         device {device:?} with a parseable sectors-written field"
                    )
                })
        })?;
    let db_bytes = read_database_bytes(db_path)?;
    Ok(WriteCounters {
        process_write_bytes,
        device_write_bytes: device_sectors * 512,
        db_bytes,
    })
}

fn read_database_bytes(db_path: &str) -> Result<u64, String> {
    grax_storage::database_physical_bytes(db_path)
        .map_err(|error| format!("database size unavailable for {db_path:?}: {error}"))
}

/// Report one phase's deltas and its amplification against the durable bytes it added.
///
/// Fails closed rather than silently clamping to a fake zero delta when a counter decreased
/// between `before` and `after` — that indicates counter reset/wrap, a device mismatch, or an
/// inconsistent snapshot pairing, none of which may be reported as genuine zero amplification.
pub fn phase_amplification(
    name: &str,
    before: WriteCounters,
    after: WriteCounters,
) -> Result<serde_json::Value, String> {
    let proc_d = after
        .process_write_bytes
        .checked_sub(before.process_write_bytes)
        .ok_or_else(|| {
            format!(
                "{name}: process write-bytes counter decreased ({} -> {}); this indicates a \
                 counter reset/wrap or an inconsistent snapshot pairing, not genuine zero \
                 amplification",
                before.process_write_bytes, after.process_write_bytes
            )
        })?;
    let dev_d = after
        .device_write_bytes
        .checked_sub(before.device_write_bytes)
        .ok_or_else(|| {
            format!(
                "{name}: device write-bytes counter decreased ({} -> {}); this indicates a \
                 counter reset/wrap, a device mismatch, or an inconsistent snapshot pairing, not \
                 genuine zero amplification",
                before.device_write_bytes, after.device_write_bytes
            )
        })?;
    let db_d = after.db_bytes.checked_sub(before.db_bytes).ok_or_else(|| {
        format!(
            "{name}: database size decreased ({} -> {}); this indicates an inconsistent \
             snapshot pairing for a workload that only grows the database, not genuine zero \
             growth",
            before.db_bytes, after.db_bytes
        )
    })?;
    let ratio = |n: u64| {
        if db_d == 0 {
            f64::NAN
        } else {
            n as f64 / db_d as f64
        }
    };
    eprintln!(
        "{name} write amplification: process {:.2} GiB, device {:.2} GiB, db grew {:.2} GiB \
         -> {:.1}x process / {:.1}x device",
        proc_d as f64 / (1 << 30) as f64,
        dev_d as f64 / (1 << 30) as f64,
        db_d as f64 / (1 << 30) as f64,
        ratio(proc_d),
        ratio(dev_d),
    );
    Ok(serde_json::json!({
        "process_write_bytes": proc_d,
        "device_write_bytes": dev_d,
        "db_growth_bytes": db_d,
        "process_amplification": ratio(proc_d),
        "device_amplification": ratio(dev_d),
    }))
}

#[cfg(test)]
mod counter_tests {
    use super::{phase_amplification, read_counters, read_database_bytes, WriteCounters};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

    fn temp_path(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().canonicalize().unwrap().join(format!(
            "grax-r7c-counter-{tag}-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn database_counter_bytes_support_file_directory_and_error_targets() {
        let file = temp_path("file");
        std::fs::write(&file, b"12345").unwrap();
        assert_eq!(read_database_bytes(file.to_str().unwrap()).unwrap(), 5);

        let directory = temp_path("directory");
        std::fs::create_dir_all(directory.join("nested")).unwrap();
        std::fs::write(directory.join("top"), b"123").unwrap();
        std::fs::write(directory.join("nested/child"), b"4567").unwrap();
        assert_eq!(read_database_bytes(directory.to_str().unwrap()).unwrap(), 7);

        let missing = temp_path("missing");
        let error = read_database_bytes(missing.to_str().unwrap()).unwrap_err();
        assert!(error.contains("database size unavailable"));
        assert!(!error.ends_with(": 0"));

        std::fs::remove_file(file).unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// An unreadable counter source must fail closed, never silently report a fake zero
    /// (07-benchmark-plan.md §1.4a). A nonexistent database path and a device name that cannot
    /// match any real `/proc/diskstats` entry make this fail on every platform: on a host without
    /// `/proc` (e.g. macOS) it fails at the process counter; on Linux it fails at the device or the
    /// database-measurement step. Either way, `Ok` is never produced from missing counters.
    #[test]
    fn unavailable_counters_fail_closed_rather_than_reporting_zero() {
        let result = read_counters(
            "/definitely/does/not/exist/grax-phase0-counter-test-db",
            "definitely-not-a-real-device-9f3b21",
        );
        let err = result.expect_err("an unreadable counter source must return Err, not a fake 0");
        assert!(
            err.contains("unavailable"),
            "error message should name which counter is unavailable, got: {err}"
        );
    }

    /// A decreased counter (reset, wrap, device mismatch, or an inconsistent snapshot pairing)
    /// must fail closed rather than being clamped to a fake zero delta by `saturating_sub`, which
    /// would read as genuine zero amplification.
    #[test]
    fn decreased_process_counter_fails_closed_rather_than_reporting_zero_delta() {
        let before = WriteCounters {
            process_write_bytes: 1_000,
            device_write_bytes: 1_000,
            db_bytes: 1_000,
        };
        let after = WriteCounters {
            process_write_bytes: 500, // decreased: reset/wrap/inconsistent snapshot.
            device_write_bytes: 2_000,
            db_bytes: 2_000,
        };
        let err = phase_amplification("test-phase", before, after)
            .expect_err("a decreased process counter must return Err, not a clamped-to-0 delta");
        assert!(
            err.contains("process") && err.contains("decreased"),
            "error message should name the decreased counter, got: {err}"
        );
    }

    /// The same guard applies independently to the device counter and the database-size
    /// counter, not only the process counter.
    #[test]
    fn decreased_device_and_db_counters_fail_closed() {
        let before = WriteCounters {
            process_write_bytes: 1_000,
            device_write_bytes: 1_000,
            db_bytes: 1_000,
        };
        let device_decreased = WriteCounters {
            process_write_bytes: 2_000,
            device_write_bytes: 500,
            db_bytes: 2_000,
        };
        let err = phase_amplification("test-phase", before, device_decreased)
            .expect_err("a decreased device counter must return Err");
        assert!(err.contains("device") && err.contains("decreased"));

        let db_decreased = WriteCounters {
            process_write_bytes: 2_000,
            device_write_bytes: 2_000,
            db_bytes: 500,
        };
        let err = phase_amplification("test-phase", before, db_decreased)
            .expect_err("a decreased database size must return Err");
        assert!(err.contains("database size") && err.contains("decreased"));
    }

    /// The success path is unaffected: non-decreasing counters still produce the same
    /// amplification report as before this fix.
    #[test]
    fn non_decreasing_counters_still_succeed() {
        let before = WriteCounters {
            process_write_bytes: 1_000,
            device_write_bytes: 1_000,
            db_bytes: 1_000,
        };
        let after = WriteCounters {
            process_write_bytes: 5_000,
            device_write_bytes: 4_000,
            db_bytes: 2_000,
        };
        let report = phase_amplification("test-phase", before, after)
            .expect("non-decreasing counters must succeed");
        assert_eq!(report["process_write_bytes"], 4_000);
        assert_eq!(report["device_write_bytes"], 3_000);
        assert_eq!(report["db_growth_bytes"], 1_000);
    }
}
