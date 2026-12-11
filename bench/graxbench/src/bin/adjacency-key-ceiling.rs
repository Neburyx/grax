//! Adjacency key-shape ceiling, measured below the Grax schema: what a commit costs when the same
//! rows are keyed by a random node id versus a monotonic edge id.
//!
//! This is a standalone redb microbenchmark. It writes raw rows into tables Grax does not define,
//! so it bypasses Grax's schema and write path (only work-target cleanup and the counters' file
//! size go through `grax-storage`) and is the one graxbench file that names the storage engine's
//! crate. It isolates key shape alone: every arm writes the same rows (20-byte keys and
//! 8-byte values, the shape of `OUT_ADJ`), with the same randomly drawn endpoints, the same commit
//! size and immediate durability. The only difference is whether the key leads with the (random)
//! node id or with the (monotonic) edge id:
//!
//! | arm | key | tables |
//! |---|---|---|
//! | `random_node_keyed` | `(node, type, edge)` | 1 |
//! | `sequential_edge_keyed` | `(edge, type, node)` | 1 |
//! | `both_directions_random` | `(node, type, edge)` | 2 |
//! | `both_directions_sequential` | `(edge, type, node)` | 2 |
//!
//! The sequential arms have no read structure at all: keyed by edge id they cannot answer
//! `neighbors(node)` without a full scan, so the gap they show is an upper bound on any real layout.
//!
//! Each arm reads the physical-write counters immediately before and after its timed row window and
//! fails closed when they cannot be read. The JSON report keeps, per arm, the process write-byte
//! delta, rows/s and bytes per written row (a both-directions arm writes two rows per logical row).
//!
//! Usage: `adjacency-key-ceiling --device NAME [--rows N] [--node-space N] [--rows-per-txn N]
//! [--cache-mib N] [--dir DIR] [--out FILE]`.
#![forbid(unsafe_code)]

use grax_storage::{destroy_database, StorageError};
use graxbench::{hash2, phase_amplification, read_counters};
use redb::{Database, TableDefinition};
use std::path::{Path, PathBuf};
use std::time::Instant;

const SEED: u64 = 0xAD1C_0000_0000_0018;
/// Every row carries the same relationship type, as a single-type adjacency table would.
const REL_TYPE: u32 = 0;
const OUT: TableDefinition<[u8; 20], u64> = TableDefinition::new("out_adj_shape");
const IN: TableDefinition<[u8; 20], u64> = TableDefinition::new("in_adj_shape");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// `(node, type, edge)`, big-endian: inserts land wherever the random node id falls.
    NodeKeyed,
    /// `(edge, type, node)`, big-endian: inserts append at the right edge of the tree.
    EdgeKeyed,
}

struct Arm {
    name: &'static str,
    shape: Shape,
    both_directions: bool,
    key: &'static str,
}

const ARMS: [Arm; 4] = [
    Arm {
        name: "random_node_keyed",
        shape: Shape::NodeKeyed,
        both_directions: false,
        key: "(node, type, edge)",
    },
    Arm {
        name: "sequential_edge_keyed",
        shape: Shape::EdgeKeyed,
        both_directions: false,
        key: "(edge, type, node)",
    },
    Arm {
        name: "both_directions_random",
        shape: Shape::NodeKeyed,
        both_directions: true,
        key: "(node, type, edge)",
    },
    Arm {
        name: "both_directions_sequential",
        shape: Shape::EdgeKeyed,
        both_directions: true,
        key: "(edge, type, node)",
    },
];

/// The 20-byte adjacency key for one endpoint of edge `edge`.
fn adjacency_key(shape: Shape, node: u64, edge: u64) -> [u8; 20] {
    let (lead, tail) = match shape {
        Shape::NodeKeyed => (node, edge),
        Shape::EdgeKeyed => (edge, node),
    };
    let mut key = [0u8; 20];
    key[..8].copy_from_slice(&lead.to_be_bytes());
    key[8..12].copy_from_slice(&REL_TYPE.to_be_bytes());
    key[12..].copy_from_slice(&tail.to_be_bytes());
    key
}

/// Row `i`'s endpoints, drawn uniformly over `node_space` and identical in every arm.
fn endpoints(i: u64, node_space: u64) -> (u64, u64) {
    (
        hash2(SEED, 1, i) % node_space,
        hash2(SEED, 2, i) % node_space,
    )
}

/// The on-disk side of one arm's work target: the path it owns and whether its destruction is
/// still outstanding. Dropping a target that is still live destroys it best-effort, so an arm that
/// panics after preparation (a counter read failing closed, for one) does not leave its file behind.
struct WorkTarget {
    path: PathBuf,
    live: bool,
}

impl WorkTarget {
    /// Clear whatever an interrupted earlier run left at `path` (a missing target is a no-op), then
    /// own the path.
    fn prepare(path: PathBuf) -> WorkTarget {
        destroy_database(&path).expect("clear the arm's work target before creating it");
        WorkTarget { path, live: true }
    }

    /// Destroy the target through the selected storage lifecycle. Runs at most once: from
    /// `OwnedWorkTarget::close` (checked) or from `Drop` (best-effort).
    fn destroy(&mut self) -> Result<(), StorageError> {
        self.live = false;
        destroy_database(&self.path)
    }
}

impl Drop for WorkTarget {
    fn drop(&mut self) {
        if self.live {
            let _ = self.destroy();
        }
    }
}

/// One arm's raw redb handle bound to the work target it lives in. `handle` is declared before
/// `target`, so on panic or early return ordinary field-order drop releases the handle before the
/// target's best-effort destruction; `close` does the same explicitly and checks the result.
struct OwnedWorkTarget<H> {
    handle: Option<H>,
    target: WorkTarget,
}

impl<H> OwnedWorkTarget<H> {
    /// Prepare `path`, then construct the handle there. A panicking `constructor` leaves the
    /// prepared target owned by this frame, so unwinding destroys it.
    fn create(path: PathBuf, constructor: impl FnOnce(&Path) -> H) -> Self {
        let target = WorkTarget::prepare(path);
        let handle = constructor(&target.path);
        OwnedWorkTarget {
            handle: Some(handle),
            target,
        }
    }

    fn handle(&self) -> &H {
        self.handle
            .as_ref()
            .expect("the handle is present until close")
    }

    /// Release the handle, then destroy the target, panicking if destruction fails.
    fn close(mut self) {
        drop(self.handle.take());
        self.target
            .destroy()
            .expect("destroy the arm's work target");
    }
}

struct Config {
    rows: u64,
    node_space: u64,
    rows_per_txn: u64,
    cache_mib: usize,
    device: String,
}

fn main() {
    let mut rows = 2_000_000u64;
    let mut node_space = 4_000_000u64;
    let mut rows_per_txn = 1_000u64;
    let mut cache_mib = 1024usize;
    let mut device: Option<String> = None;
    let mut dir = String::from("data");
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().expect("missing value");
        match k.as_str() {
            "--rows" => rows = v().parse().unwrap(),
            "--node-space" => node_space = v().parse().unwrap(),
            "--rows-per-txn" => rows_per_txn = v().parse().unwrap(),
            "--cache-mib" => cache_mib = v().parse().unwrap(),
            "--device" => device = Some(v()),
            "--dir" => dir = v(),
            "--out" => out = Some(v()),
            other => panic!("unknown arg {other}"),
        }
    }
    let config = Config {
        rows,
        node_space,
        rows_per_txn,
        cache_mib,
        device: device.expect("--device is required (the block device backing --dir)"),
    };
    assert!(config.rows > 0, "--rows must be at least 1");
    assert!(config.node_space > 0, "--node-space must be at least 1");
    assert!(config.rows_per_txn > 0, "--rows-per-txn must be at least 1");

    std::fs::create_dir_all(&dir).expect("create the work-target directory");
    // Canonicalize the work-target directory before any database path is derived from it: the
    // default rig path and, especially, a locally-supplied `--dir "$TMPDIR"` may traverse an OS
    // temp-dir alias (e.g. macOS's `/var` -> `/private/var`), which `destroy_database`'s own
    // symlink-safety check rejects. Resolving once here keeps every arm's path canonical.
    let canonical_root =
        std::fs::canonicalize(&dir).expect("canonicalize the work-target directory");

    let mut arms = serde_json::Map::new();
    for arm in &ARMS {
        eprintln!("=== arm {} ===", arm.name);
        let result = run_arm(&canonical_root, arm, &config);
        arms.insert(arm.name.to_owned(), result);
    }

    let report = serde_json::json!({
        "rows": config.rows,
        "node_space": config.node_space,
        "rows_per_txn": config.rows_per_txn,
        "cache_mib": config.cache_mib,
        "device": config.device,
        "arms": arms,
    });
    let text = serde_json::to_string_pretty(&report).unwrap();
    println!("{text}");
    if let Some(p) = out {
        std::fs::write(p, text).unwrap();
    }
}

/// One arm on a fresh file: create the tables untimed, read the counters, time the row window,
/// read the counters again, then close the handle and destroy the file. The amplification summary
/// goes to stderr; the returned object is the arm's report entry.
fn run_arm(canonical_root: &Path, arm: &Arm, config: &Config) -> serde_json::Value {
    let name = arm.name;
    let target_path = canonical_root.join(format!(
        "adj-key-ceiling-{}-{name}.redb",
        std::process::id()
    ));
    let path_text = target_path.to_string_lossy().into_owned();
    let owned = OwnedWorkTarget::create(target_path, |path| {
        redb::Builder::new()
            .set_cache_size(config.cache_mib << 20)
            .create(path)
            .expect("create the arm's raw database")
    });
    let db = owned.handle();
    create_tables(db, arm);

    let before = read_counters(&path_text, &config.device).expect("read physical-I/O counters");
    let t = Instant::now();
    let written = write_rows(db, arm, config.rows, config.node_space, config.rows_per_txn);
    let secs = t.elapsed().as_secs_f64();
    let after = read_counters(&path_text, &config.device).expect("read physical-I/O counters");
    phase_amplification(name, before, after).expect("compute write amplification");
    owned.close();

    let process_write_bytes = after.process_write_bytes - before.process_write_bytes;
    let rows_per_sec = written as f64 / secs;
    let bytes_per_row = process_write_bytes as f64 / written as f64;
    eprintln!("{name}: {rows_per_sec:.0} rows/s, {bytes_per_row:.0} B/row");
    serde_json::json!({
        "key": arm.key,
        "tables": if arm.both_directions { 2 } else { 1 },
        "secs": secs,
        "rows_written": written,
        "rows_per_sec": rows_per_sec,
        "process_write_bytes": process_write_bytes,
        "bytes_per_row": bytes_per_row,
    })
}

/// Create the arm's tables in one untimed commit, so the timed window starts from empty tables.
fn create_tables(db: &Database, arm: &Arm) {
    let w = db.begin_write().expect("begin table creation");
    w.open_table(OUT).expect("create out table");
    if arm.both_directions {
        w.open_table(IN).expect("create in table");
    }
    w.commit().expect("commit table creation");
}

/// The timed window: `rows` logical rows, `rows_per_txn` per immediately durable commit. Returns
/// the number of table rows written (two per logical row for a both-directions arm).
fn write_rows(db: &Database, arm: &Arm, rows: u64, node_space: u64, rows_per_txn: u64) -> u64 {
    let mut i = 0u64;
    while i < rows {
        let end = (i + rows_per_txn).min(rows);
        let mut w = db.begin_write().expect("begin write");
        w.set_durability(redb::Durability::Immediate)
            .expect("set immediate durability");
        {
            let mut out = w.open_table(OUT).expect("open out table");
            let mut inward = arm
                .both_directions
                .then(|| w.open_table(IN).expect("open in table"));
            for edge in i..end {
                let (src, dst) = endpoints(edge, node_space);
                out.insert(adjacency_key(arm.shape, src, edge), dst)
                    .expect("insert out row");
                if let Some(table) = inward.as_mut() {
                    table
                        .insert(adjacency_key(arm.shape, dst, edge), src)
                        .expect("insert in row");
                }
            }
        }
        w.commit().expect("commit rows");
        i = end;
    }
    if arm.both_directions {
        rows * 2
    } else {
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn scratch_path(name: &str) -> PathBuf {
        std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!(
                "adjacency-key-test-{}-{name}.db",
                std::process::id()
            ))
    }

    #[test]
    fn keys_are_twenty_big_endian_bytes_in_the_shape_order() {
        let node = adjacency_key(
            Shape::NodeKeyed,
            0x0102_0304_0506_0708,
            0x1112_1314_1516_1718,
        );
        assert_eq!(&node[..8], &0x0102_0304_0506_0708u64.to_be_bytes());
        assert_eq!(&node[8..12], &REL_TYPE.to_be_bytes());
        assert_eq!(&node[12..], &0x1112_1314_1516_1718u64.to_be_bytes());
        let edge = adjacency_key(
            Shape::EdgeKeyed,
            0x0102_0304_0506_0708,
            0x1112_1314_1516_1718,
        );
        assert_eq!(&edge[..8], &0x1112_1314_1516_1718u64.to_be_bytes());
        assert_eq!(&edge[12..], &0x0102_0304_0506_0708u64.to_be_bytes());

        // Edge-keyed keys sort in edge order whatever the node; node-keyed keys follow the node.
        let edge_keys: Vec<[u8; 20]> = (0..100u64)
            .map(|e| adjacency_key(Shape::EdgeKeyed, endpoints(e, 1_000).0, e))
            .collect();
        assert!(edge_keys.windows(2).all(|w| w[0] < w[1]));
        let node_keys: Vec<[u8; 20]> = (0..100u64)
            .map(|e| adjacency_key(Shape::NodeKeyed, endpoints(e, 1_000).0, e))
            .collect();
        assert!(!node_keys.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn endpoints_are_deterministic_and_in_range() {
        for i in 0..1_000u64 {
            let (src, dst) = endpoints(i, 37);
            assert!(src < 37 && dst < 37);
            assert_eq!((src, dst), endpoints(i, 37));
        }
        let distinct: std::collections::BTreeSet<u64> =
            (0..1_000u64).map(|i| endpoints(i, 1_000_000).0).collect();
        assert!(distinct.len() > 990);
    }

    #[test]
    fn arms_keep_the_recorded_order_and_cross_shape_with_direction_count() {
        let names: Vec<&str> = ARMS.iter().map(|arm| arm.name).collect();
        assert_eq!(
            names,
            [
                "random_node_keyed",
                "sequential_edge_keyed",
                "both_directions_random",
                "both_directions_sequential",
            ]
        );
        for arm in &ARMS {
            let expected_key = match arm.shape {
                Shape::NodeKeyed => "(node, type, edge)",
                Shape::EdgeKeyed => "(edge, type, node)",
            };
            assert_eq!(arm.key, expected_key, "{}", arm.name);
            assert_eq!(arm.name.starts_with("both_"), arm.both_directions);
        }
    }

    #[test]
    fn every_arm_writes_each_row_under_its_shape() {
        for arm in &ARMS {
            let path = scratch_path(arm.name);
            let owned = OwnedWorkTarget::create(path.clone(), |p| Database::create(p).unwrap());
            let db = owned.handle();
            create_tables(db, arm);
            let written = write_rows(db, arm, 250, 64, 40);
            assert_eq!(written, if arm.both_directions { 500 } else { 250 });
            // Read back by removal inside a transaction that is then aborted: `remove` is the
            // table's own method, so the check needs no extra trait import.
            let w = db.begin_write().unwrap();
            {
                let mut out = w.open_table(OUT).unwrap();
                for edge in 0..250u64 {
                    let (src, dst) = endpoints(edge, 64);
                    let stored = out.remove(adjacency_key(arm.shape, src, edge)).unwrap();
                    assert_eq!(
                        stored.map(|v| v.value()),
                        Some(dst),
                        "{} row {edge}",
                        arm.name
                    );
                }
                if arm.both_directions {
                    let mut inward = w.open_table(IN).unwrap();
                    for edge in 0..250u64 {
                        let (src, dst) = endpoints(edge, 64);
                        let stored = inward.remove(adjacency_key(arm.shape, dst, edge)).unwrap();
                        assert_eq!(
                            stored.map(|v| v.value()),
                            Some(src),
                            "{} in row {edge}",
                            arm.name
                        );
                    }
                }
            }
            w.abort().unwrap();
            owned.close();
            assert!(!path.exists(), "{} left its work target", arm.name);
        }
    }

    #[test]
    fn work_target_is_destroyed_on_panic() {
        let path = scratch_path("panic");
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _owned = OwnedWorkTarget::create(path.clone(), |p| Database::create(p).unwrap());
            assert!(path.exists());
            panic!("arm panicked after construction");
        }));
        assert!(result.is_err());
        assert!(!path.exists());
    }
}
