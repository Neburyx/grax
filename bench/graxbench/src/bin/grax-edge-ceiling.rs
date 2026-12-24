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
//! (`crates/grax-storage/src/tables.rs`). The experiment and the rates above are history from redb, a
//! copy-on-write B-tree whose in-place fast path fired only for a page already dirtied in the current
//! transaction, so a commit's cost tracked how many *distinct* leaves it touched — which made each
//! direction's key locality an independent factor. Crossing them separates the two:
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
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::{NodeId, PropMap};
use grax_storage::destroy_database;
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

/// One arm's private work area: a directory reserved under `parent` by exclusive creation, so
/// nothing that already exists is reused, adopted or removed. The database lives at `<area>/db`.
/// Dropping a live area removes the whole of it, which covers a panic during construction (when a
/// partial database that `destroy_database` would refuse is all there is) and any later panic.
struct WorkArea {
    area: PathBuf,
    live: bool,
}

impl WorkArea {
    fn reserve(parent: &Path, name: &str) -> WorkArea {
        for attempt in 0..16 {
            let area = parent.join(format!(
                "grax-edge-ceiling-{}-{name}-{attempt}",
                std::process::id()
            ));
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(false);
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            match builder.create(&area) {
                Ok(()) => return WorkArea { area, live: true },
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("reserve the arm's work area: {error}"),
            }
        }
        panic!("no free work area name under {}", parent.display());
    }

    fn database(&self) -> PathBuf {
        self.area.join("db")
    }
}

impl Drop for WorkArea {
    fn drop(&mut self) {
        if self.live {
            let _ = std::fs::remove_dir_all(&self.area);
        }
    }
}

/// One arm's database handle bound to the work area it lives in. `handle` is declared before
/// `area`, so on panic or early return ordinary field-order drop releases the handle before the
/// area is removed; `close` does the same explicitly, destroys the database through the storage
/// lifecycle (checked) and removes the then-empty area.
struct OwnedWorkTarget<H> {
    handle: Option<H>,
    area: WorkArea,
}

impl<H> OwnedWorkTarget<H> {
    /// Reserve an area under `parent`, then construct the handle in it. A panicking `constructor`
    /// leaves the reserved area owned by this frame, so unwinding removes it.
    fn create(parent: &Path, name: &str, constructor: impl FnOnce(&Path) -> H) -> Self {
        let area = WorkArea::reserve(parent, name);
        let handle = constructor(&area.database());
        OwnedWorkTarget {
            handle: Some(handle),
            area,
        }
    }

    fn handle(&self) -> &H {
        self.handle
            .as_ref()
            .expect("the handle is present until close")
    }

    /// Release the handle, destroy the database, then remove the empty area, panicking on failure.
    /// The area stays live until its removal has succeeded, so a failure here is cleaned on unwind.
    fn close(mut self) {
        drop(self.handle.take());
        destroy_database(self.area.database()).expect("destroy the arm's work target");
        std::fs::remove_dir(&self.area.area).expect("remove the arm's work area");
        self.area.live = false;
    }
}

/// The write lane the executable runs with. With the default 11264 MiB ceiling and 4096 MiB cache
/// it leaves 11264 - 4096 - 1 - 6144 = 1023 MiB of the ceiling unreserved.
const EXECUTABLE_WRITE_MIB: u64 = 6144;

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
    // Canonicalize the OS temp-dir root before deriving any database path from it: on macOS,
    // `std::env::temp_dir()` resolves under `/var`, itself a symlink to `/private/var`, which
    // `destroy_database`'s own symlink-safety check rejects.
    let parent = std::fs::canonicalize(std::env::temp_dir())
        .expect("canonicalize the OS temp directory root");

    let mut arms = serde_json::Map::new();
    let mut rates: Vec<(&str, f64)> = Vec::new();
    for arm in ARMS {
        if only.as_deref().is_some_and(|want| want != arm.name) {
            continue;
        }
        eprintln!("=== arm {} ===", arm.name);
        let (edge_secs, node_secs) = run_edge_phase(
            &parent,
            &budget,
            &spec,
            node_batch,
            edge_batch,
            EXECUTABLE_WRITE_MIB,
            arm,
        );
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
    parent: &Path,
    budget: &Budget,
    spec: &Spec,
    node_batch: u64,
    edge_batch: u64,
    write_mib: u64,
    arm: &Arm,
) -> (f64, f64) {
    let owned = OwnedWorkTarget::create(parent, arm.name, |path| {
        create_db(
            &path.to_string_lossy(),
            *budget,
            load_limits(64_000_000, write_mib),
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

    /// The smoke test's write lane: 64 + 1 + 64 = 129 MiB fits the 512 MiB test ceiling.
    const TEST_WRITE_MIB: u64 = 64;
    const TEST_BUDGET: Budget = Budget {
        ceiling_mib: 512,
        cache_mib: 64,
    };

    /// A unique, empty parent for one test, removed with whatever is left in it.
    struct Parent(PathBuf);

    impl Parent {
        fn new(name: &str) -> Parent {
            let path = std::fs::canonicalize(std::env::temp_dir())
                .unwrap()
                .join(format!(
                    "grax-edge-ceiling-test-{}-{name}",
                    std::process::id()
                ));
            std::fs::create_dir(&path).unwrap();
            Parent(path)
        }

        /// Every name in the parent, sorted.
        fn inventory(&self) -> Vec<std::ffi::OsString> {
            let mut names: Vec<_> = std::fs::read_dir(&self.0)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            names
        }
    }

    impl Drop for Parent {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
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
    fn every_arm_commits_one_edge_per_node_and_removes_its_work_area() {
        let spec = Spec::new(64, 1);
        let parent = Parent::new("arms");
        for arm in ARMS {
            let (edge_secs, node_secs) =
                run_edge_phase(&parent.0, &TEST_BUDGET, &spec, 16, 8, TEST_WRITE_MIB, arm);
            assert!(edge_secs > 0.0 && node_secs > 0.0, "{}", arm.name);
            assert!(
                parent.inventory().is_empty(),
                "{} left its work area",
                arm.name
            );
        }
    }

    /// Runs a scenario that must panic with a message starting `expected`, so a failed
    /// reservation, construction or fixture write cannot pass for the intended panic.
    fn expect_panic<T>(expected: &str, scenario: impl FnOnce() -> T) {
        let payload = catch_unwind(AssertUnwindSafe(scenario))
            .err()
            .expect("the scenario must panic");
        let message = payload
            .downcast_ref::<&str>()
            .map(|message| (*message).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .expect("a string panic payload");
        assert!(message.starts_with(expected), "{message}");
    }

    #[test]
    fn work_area_is_removed_on_close_on_panic_and_on_a_partial_constructor() {
        let parent = Parent::new("outcomes");
        // Paths an earlier scheme or run may have left: never reused, adopted or removed.
        let pid = std::process::id();
        let old_scheme = parent.0.join(format!("grax-edge-ceiling-{pid}-close.db"));
        let taken = parent.0.join(format!("grax-edge-ceiling-{pid}-close-0"));
        for (path, sentinel) in [(&old_scheme, "old scheme"), (&taken, "collision")] {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("sentinel"), sentinel).unwrap();
        }
        let baseline = parent.inventory();
        let untouched = || {
            assert_eq!(parent.inventory(), baseline);
            assert_eq!(
                std::fs::read(old_scheme.join("sentinel")).unwrap(),
                b"old scheme"
            );
            assert_eq!(std::fs::read(taken.join("sentinel")).unwrap(), b"collision");
        };

        let owned = OwnedWorkTarget::create(&parent.0, "close", small_db);
        let area = owned.area.area.clone();
        assert_ne!(area, taken);
        assert_eq!(parent.inventory().len(), baseline.len() + 1);
        assert!(area.join("db").is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&area).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        owned.close();
        untouched();

        expect_panic("arm panicked after construction", || {
            let _owned = OwnedWorkTarget::create(&parent.0, "panic", small_db);
            panic!("arm panicked after construction");
        });
        untouched();

        expect_panic("constructor panicked after a complete database", || {
            OwnedWorkTarget::<()>::create(&parent.0, "complete", |path| {
                let _database = small_db(path);
                panic!("constructor panicked after a complete database");
            })
        });
        untouched();

        // Destroy refuses a directory that is not a complete store; the area guard does not need it.
        expect_panic("constructor panicked after a partial database", || {
            OwnedWorkTarget::<()>::create(&parent.0, "partial", |path| {
                std::fs::create_dir(path).unwrap();
                std::fs::write(path.join("partial"), b"partial").unwrap();
                panic!("constructor panicked after a partial database");
            })
        });
        untouched();

        // A failed checked removal keeps the area live, so unwinding still removes it.
        let owned = OwnedWorkTarget::create(&parent.0, "stuck", small_db);
        std::fs::write(owned.area.area.join("extra"), b"extra").unwrap();
        expect_panic("remove the arm's work area", move || owned.close());
        untouched();
    }
}
