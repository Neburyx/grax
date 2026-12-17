//! Edge-creation ceiling: how fast edges commit when their adjacency key locality is controlled,
//! with node creation run first and timed separately so the reported rate covers only the edge
//! phase.
//!
//! Each arm builds a fresh database under the OS temp directory, loads `--nodes` nodes through the
//! batched `ingest` path, then creates exactly one `KNOWS` edge per node, `--edge-batch` edges per
//! committed transaction. Every arm does the same work; they differ only in which keys each commit
//! touches. At 10M nodes the both-sequential arm measured 134,817 edges/s against 8,755 edges/s,
//! the 15.4x ceiling the IMDB benchmark findings cite.
//!
//! **The 2x2 factorial (Core-P6B write-perf investigation).** Under schema v2 every `create_edge`
//! writes three adjacency rows: `OUT_ADJ`/`OUT_PAIR` keyed by `src`, and `IN_ADJ` keyed by `dst`
//! (`crates/grax-storage/src/tables.rs`). redb is a copy-on-write B-tree whose in-place fast path
//! fires only for a page already dirtied in the current transaction, so a commit's cost tracks how
//! many *distinct* leaves it touches — which makes each direction's key locality an independent
//! factor. Crossing them separates the two:
//!
//! | arm | iteration order | destination rule | `OUT_ADJ`/`OUT_PAIR` keys | `IN_ADJ` keys |
//! |---|---|---|---|---|
//! | `both_sequential` | ascending `src` | `dst = src + 1` | sequential | sequential |
//! | `out_sequential_in_random` | ascending `src` | `dst = hash(src)` | sequential | random |
//! | `out_random_in_sequential` | permuted `src` | `dst = iteration index` | random | sequential |
//! | `both_random` | permuted `src` | `dst = src + 1` | random | random |
//!
//! The both-sequential arm is the rate a globally sorted two-pass loader would commit at; the
//! both-random arm is the shape an unsorted load commits.
//! *What no measurement has yet isolated is how the two directions divide* the available prize,
//! which is exactly what decides whether the unscheduled two-pass sorted loader ("Option 3",
//! ADR-012/017/018-gated) is worth drafting an amendment for: if one direction dominates, a cheaper
//! one-sided fix may capture most of it; if they multiply, only the full two-pass design can.
//!
//! Usage: `grax-edge-ceiling [--nodes N] [--node-batch N] [--edge-batch N] [--ceiling-mib N]
//! [--cache-mib N] [--only ARM] [--out FILE]`. `--only` runs the one arm with that name (an
//! unmatched name runs none). The JSON report goes to stdout and, with `--out`, to that file as
//! well; `speedup_over_slowest_arm` divides each arm's edge rate by the slowest arm's.
#![forbid(unsafe_code)]

use grax::{NodeId, PropMap};
use grax_storage::{destroy_database, StorageError};
use graxbench::{
    create_db, hash2, intern, load_limits, load_nodes_batch, splitmix64, Budget, Spec,
};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Which order the source nodes are visited in, which fixes `OUT_*` key locality (and, because
/// `EdgeId`s allocate immediately before each insert, also the physical adjacency layout).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Order {
    /// `src` ascending: `OUT_*` inserts are right-edge appends.
    Ascending,
    /// `src` in a deterministic permutation: `OUT_*` inserts land at random positions.
    Permuted,
}

/// How each edge's destination is chosen, which fixes `IN_*` key locality.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DstRule {
    /// `dst = (src + 1) % n` — tracks `src`, so `IN_*` locality mirrors the iteration order.
    NextSrc,
    /// `dst = hash(src) % n` — uniform, so `IN_*` inserts are random regardless of iteration order.
    HashOfSrc,
    /// `dst = ids[iteration index]` — ascending in visit order, so `IN_*` inserts are appends even
    /// when `src` is permuted. This is the arm that isolates `OUT_*` locality on its own.
    IterationIndex,
}

struct Arm {
    name: &'static str,
    order: Order,
    dst: DstRule,
    out_locality: &'static str,
    in_locality: &'static str,
}

const ARMS: &[Arm] = &[
    Arm {
        name: "both_sequential",
        order: Order::Ascending,
        dst: DstRule::NextSrc,
        out_locality: "sequential",
        in_locality: "sequential",
    },
    Arm {
        name: "out_sequential_in_random",
        order: Order::Ascending,
        dst: DstRule::HashOfSrc,
        out_locality: "sequential",
        in_locality: "random",
    },
    Arm {
        name: "out_random_in_sequential",
        order: Order::Permuted,
        dst: DstRule::IterationIndex,
        out_locality: "random",
        in_locality: "sequential",
    },
    Arm {
        name: "both_random",
        order: Order::Permuted,
        dst: DstRule::NextSrc,
        out_locality: "random",
        in_locality: "random",
    },
];

/// The on-disk side of one arm's work target: the path it owns and whether its destruction is
/// still outstanding. Dropping a target that is still live destroys it best-effort, so an arm that
/// panics after preparation does not leave its database behind.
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

/// One arm's database handle bound to the work target it lives in. `handle` is declared before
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

fn main() {
    let mut nodes = 10_000_000u64;
    let mut node_batch = 100_000u64;
    let mut edge_batch = 100_000u64;
    let mut ceiling_mib = 11 * 1024usize;
    let mut cache_mib = 4 * 1024usize;
    let mut only: Option<String> = None;
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().expect("missing value");
        match k.as_str() {
            "--nodes" => nodes = v().parse().unwrap(),
            "--node-batch" => node_batch = v().parse().unwrap(),
            "--edge-batch" => edge_batch = v().parse().unwrap(),
            "--ceiling-mib" => ceiling_mib = v().parse().unwrap(),
            "--cache-mib" => cache_mib = v().parse().unwrap(),
            "--only" => only = Some(v()),
            "--out" => out = Some(v()),
            other => panic!("unknown arg {other}"),
        }
    }
    let budget = Budget {
        ceiling_mib,
        cache_mib,
    };
    let spec = Spec::new(nodes, 1);

    let mut arms = serde_json::Map::new();
    let mut rates: Vec<(&str, f64)> = Vec::new();
    for arm in ARMS {
        if only.as_deref().is_some_and(|want| want != arm.name) {
            continue;
        }
        eprintln!("=== arm {} ===", arm.name);
        let (edge_secs, node_secs) = run_edge_phase(&budget, &spec, node_batch, edge_batch, arm);
        let rate = nodes as f64 / edge_secs;
        eprintln!(
            "{}: {:.1}s edges, {:.0} edges/s (OUT {}, IN {})",
            arm.name, edge_secs, rate, arm.out_locality, arm.in_locality
        );
        rates.push((arm.name, rate));
        arms.insert(
            arm.name.to_owned(),
            serde_json::json!({
                "out_locality": arm.out_locality,
                "in_locality": arm.in_locality,
                "node_secs": node_secs,
                "edge_secs": edge_secs,
                "edge_rate_per_sec": rate,
            }),
        );
    }

    // Ratios against the slowest arm, so each direction's isolated contribution is directly
    // readable rather than left to the reader to divide out.
    let baseline = rates.iter().map(|(_, r)| *r).fold(f64::INFINITY, f64::min);
    let speedups: serde_json::Map<String, serde_json::Value> = rates
        .iter()
        .map(|(name, r)| ((*name).to_owned(), serde_json::json!(r / baseline)))
        .collect();

    let report = serde_json::json!({
        "engine": "grax",
        "phase": "edge-ceiling (isolated from node creation)",
        "nodes": nodes,
        "edges_per_arm": nodes,
        "node_batch": node_batch,
        "edge_batch": edge_batch,
        "memory": {"ceiling_mib": ceiling_mib, "store_cache_mib": cache_mib, "redb_cache_mib": cache_mib},
        "arms": arms,
        "speedup_over_slowest_arm": speedups,
    });
    let text = serde_json::to_string_pretty(&report).unwrap();
    println!("{text}");
    if let Some(p) = out {
        std::fs::write(p, text).unwrap();
    }
}

/// A deterministic permutation of `0..n`, Fisher-Yates driven by the harness's own SplitMix64 so
/// the arm is reproducible run to run (and identical across machines) without pulling in an RNG.
fn permutation(n: u64, seed: u64) -> Vec<u64> {
    let mut v: Vec<u64> = (0..n).collect();
    let mut state = seed;
    for i in (1..v.len()).rev() {
        state = splitmix64(state);
        let j = (state % (i as u64 + 1)) as usize;
        v.swap(i, j);
    }
    v
}

/// Build a fresh database, load `spec.nodes` nodes (timed but reported separately), then time ONLY
/// the edge-creation phase for `arm`. Every arm creates exactly `spec.nodes` edges — one per source
/// node — so the arms differ *only* in key locality, never in work volume.
fn run_edge_phase(
    budget: &Budget,
    spec: &Spec,
    node_batch: u64,
    edge_batch: u64,
    arm: &Arm,
) -> (f64, f64) {
    // Canonicalize the OS temp-dir root before deriving the database path from it: on macOS,
    // `std::env::temp_dir()` resolves under `/var`, itself a symlink to `/private/var`, which
    // `destroy_database`'s own symlink-safety check rejects. Resolving once here keeps the
    // derived path already-canonical; canonicalization runs outside the measured phase below.
    let temp_root = std::fs::canonicalize(std::env::temp_dir())
        .expect("canonicalize the OS temp directory root");
    let path = temp_root.join(format!(
        "grax-edge-ceiling-{}-{}.db",
        std::process::id(),
        arm.name
    ));
    let owned = OwnedWorkTarget::create(path, |path| {
        create_db(
            &path.to_string_lossy(),
            *budget,
            load_limits(64_000_000, 8192),
        )
    });
    let db = owned.handle();
    let dict = intern(db);
    let (node_secs, ids) = load_nodes_batch(db, &dict, spec, node_batch, false);

    // The visit order fixes `OUT_*` locality; materialized up front so it is not part of the
    // timed region.
    let visit: Vec<u64> = match arm.order {
        Order::Ascending => (0..spec.nodes).collect(),
        Order::Permuted => permutation(spec.nodes, spec.seed ^ 0x9E37_79B9),
    };

    let span = edge_batch.max(1) as usize;
    let t = Instant::now();
    let mut i = 0usize;
    while i < visit.len() {
        let end = (i + span).min(visit.len());
        let w = db.storage().begin_write().expect("begin write");
        w.ingest(|b| {
            for (offset, &src) in visit[i..end].iter().enumerate() {
                let dst = match arm.dst {
                    DstRule::NextSrc => (src + 1) % spec.nodes,
                    DstRule::HashOfSrc => hash2(spec.seed, 0xE_D6E, src) % spec.nodes,
                    DstRule::IterationIndex => (i + offset) as u64 % spec.nodes,
                };
                b.create_edge(
                    ids[src as usize],
                    ids[dst as usize],
                    dict.knows,
                    PropMap::new(),
                )?;
            }
            Ok(())
        })
        .expect("ingest edges");
        w.commit().expect("commit edges");
        i = end;
        if i.is_multiple_of(span * 10) || i == visit.len() {
            eprintln!(
                "  {} {i}/{} {:.0}/s",
                arm.name,
                visit.len(),
                i as f64 / t.elapsed().as_secs_f64()
            );
        }
    }
    let edge_secs = t.elapsed().as_secs_f64();

    let verified_edges = db.storage().edge_count().expect("verify edge count");
    assert_eq!(verified_edges, spec.nodes, "one edge per node expected");

    owned.close();
    let _: Vec<NodeId> = ids;
    (edge_secs, node_secs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    const TEST_BUDGET: Budget = Budget {
        ceiling_mib: 512,
        cache_mib: 64,
    };

    fn scratch_path(name: &str) -> PathBuf {
        std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!(
                "grax-edge-ceiling-test-{}-{name}.db",
                std::process::id()
            ))
    }

    fn small_db(path: &Path) -> grax::Database {
        create_db(
            &path.to_string_lossy(),
            TEST_BUDGET,
            load_limits(1_000_000, 64),
        )
    }

    #[test]
    fn arms_cross_both_localities_once_each() {
        let mut cells: Vec<(&str, &str)> = ARMS
            .iter()
            .map(|arm| (arm.out_locality, arm.in_locality))
            .collect();
        cells.sort_unstable();
        assert_eq!(
            cells,
            [
                ("random", "random"),
                ("random", "sequential"),
                ("sequential", "random"),
                ("sequential", "sequential"),
            ]
        );
        for arm in ARMS {
            let out = match arm.order {
                Order::Ascending => "sequential",
                Order::Permuted => "random",
            };
            let inward = match arm.dst {
                DstRule::NextSrc => out,
                DstRule::HashOfSrc => "random",
                DstRule::IterationIndex => "sequential",
            };
            assert_eq!(
                (arm.out_locality, arm.in_locality),
                (out, inward),
                "{}",
                arm.name
            );
        }
    }

    #[test]
    fn permutation_is_a_seeded_bijection() {
        let p = permutation(1_000, 7);
        let mut sorted = p.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..1_000).collect::<Vec<u64>>());
        assert_eq!(p, permutation(1_000, 7));
        assert_ne!(p, permutation(1_000, 8));
        assert_ne!(p, sorted);
    }

    #[test]
    fn every_arm_commits_one_edge_per_node_and_removes_its_target() {
        let spec = Spec::new(64, 1);
        let root = std::fs::canonicalize(std::env::temp_dir()).unwrap();
        for arm in ARMS {
            let (edge_secs, node_secs) = run_edge_phase(&TEST_BUDGET, &spec, 16, 8, arm);
            assert!(edge_secs > 0.0 && node_secs > 0.0, "{}", arm.name);
            let path = root.join(format!(
                "grax-edge-ceiling-{}-{}.db",
                std::process::id(),
                arm.name
            ));
            assert!(!path.exists(), "{} left its work target", arm.name);
        }
    }

    #[test]
    fn work_target_is_destroyed_on_close_and_on_panic() {
        let closed = scratch_path("close");
        let owned = OwnedWorkTarget::create(closed.clone(), small_db);
        assert!(closed.exists());
        owned.close();
        assert!(!closed.exists());

        let panicked = scratch_path("panic");
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _owned = OwnedWorkTarget::create(panicked.clone(), small_db);
            assert!(panicked.exists());
            panic!("arm panicked after construction");
        }));
        assert!(result.is_err());
        assert!(!panicked.exists());

        // A constructor that panics leaves the prepared target to the unwind.
        #[cfg(feature = "backend-redb")]
        {
            let partial = scratch_path("constructor");
            let result = catch_unwind(AssertUnwindSafe(|| {
                OwnedWorkTarget::<()>::create(partial.clone(), |path| {
                    std::fs::write(path, b"partial").unwrap();
                    panic!("constructor panicked");
                })
            }));
            assert!(result.is_err());
            assert!(!partial.exists());
        }
        #[cfg(feature = "backend-rocksdb")]
        {
            let complete = scratch_path("constructor-complete");
            let result = catch_unwind(AssertUnwindSafe(|| {
                OwnedWorkTarget::<()>::create(complete.clone(), |path| {
                    let _database = small_db(path);
                    panic!("constructor panicked");
                })
            }));
            assert!(result.is_err());
            assert!(!complete.exists());

            // Destroy refuses a directory that is not a complete store, and `Drop` has nowhere to
            // report that, so a partial target stays behind.
            let partial = scratch_path("constructor-partial");
            let result = catch_unwind(AssertUnwindSafe(|| {
                OwnedWorkTarget::<()>::create(partial.clone(), |path| {
                    std::fs::create_dir(path).unwrap();
                    std::fs::write(path.join("partial"), b"partial").unwrap();
                    panic!("constructor panicked");
                })
            }));
            assert!(result.is_err());
            assert!(destroy_database(&partial).is_err());
            assert_eq!(std::fs::read(partial.join("partial")).unwrap(), b"partial");
            std::fs::remove_dir_all(&partial).unwrap();
        }
    }
}
