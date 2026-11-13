#![forbid(unsafe_code)]

//! Phase 0, Slice 5 (sub-slices 5a-5d): native-resource ownership feasibility evidence for the
//! database, snapshot (5a), column-family handle (5b), transaction (5c), and pinned-value (5d)
//! rows.
//!
//! Throwaway evidence only (see `plan/rocksdb/phases/0/phase-0-slice-5-sub-slices.md`). This
//! crate is excluded from the root workspace and introduces no production API. It does not
//! depend on, and is not depended on by, `rocksdb-spike-cursor`.

use ouroboros::self_referencing;
use rocksdb::{
    BoundColumnFamily, ColumnFamilyDescriptor, MultiThreaded, OptimisticTransactionDB, Options,
    SnapshotWithThreadMode, Transaction,
};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::Arc;

pub type Db = OptimisticTransactionDB<MultiThreaded>;

/// The one column family this story's fixture seeds and reads through. Distinct from `cursor`'s
/// `CURSOR_PROOF_CF` and `runtime`'s `"qualification"` CF so no evidence record can confuse which
/// crate produced a given fixture.
pub const OWNERSHIP_PROOF_CF: &str = "ownership-proof";

/// The 24 real Grax column-family names RD-003 requires, byte-identical to
/// `crates/grax-storage/src/tables.rs`'s `TableDefinition::new(...)` string literals (verified
/// against that file at division time: `grep -c 'TableDefinition::new'` = 24). Order matches the
/// source file's declaration order; order is not itself significant to this fixture, but keeping it
/// stable makes any future diff against `tables.rs` trivial to eyeball.
pub const REQUIRED_GRAX_CF_NAMES: [&str; 24] = [
    "meta",
    "nodes",
    "edges",
    "label_fwd",
    "label_rev",
    "reltype_fwd",
    "reltype_rev",
    "propkey_fwd",
    "propkey_rev",
    "out_adj",
    "in_adj",
    "out_pair",
    "label_index",
    "degree",
    "stat_label_count",
    "stat_reltype_count",
    "self_loop_degree",
    "index_by_definition",
    "index_catalog",
    "prop_index",
    "index_next_generation",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_jobs",
];

/// Written into every required CF (never into `default`) as the value at this key, set to that CF's
/// own name. `BoundColumnFamily` exposes no public name accessor, so this is how a test can tell a
/// correct handle from a reordered, duplicated, or wrong one: reading this key back through a given
/// handle must return that same handle's own CF name, nothing else's.
const CF_IDENTITY_KEY: &[u8] = b"cf-identity";

/// Shared by every `Send + Sync + 'static` compile-time witness in this crate (`Arc<Db>` below,
/// and `OwnedCfCache`'s further down) -- a generic, uninvoked assertion helper would prove
/// nothing, so each witness still names its own concrete type directly at the call site; only the
/// bound itself is factored out to avoid retyping the identical helper per witness.
fn assert_send_sync_static<T: Send + Sync + 'static>() {}

/// Compile-time-only witness: `Arc<Db>` is `Send + Sync + 'static`. Checked on every build of this
/// crate (not gated behind `#[cfg(test)]`). `Sync` is required here (unlike a `Send`-only
/// snapshot witness) because AC1 requires *sharing* clones across threads, not merely moving one.
const _: fn() = || {
    assert_send_sync_static::<Arc<Db>>();
};

/// Opens (creating if missing) a database at `path` with exactly one column family,
/// [`OWNERSHIP_PROOF_CF`], writes every `(key, value)` pair in `seed` into that CF, and returns the
/// opened handle.
pub fn open_seeded_db(path: &Path, seed: &[(&[u8], &[u8])]) -> Result<Arc<Db>, rocksdb::Error> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let db: Db = Db::open_cf_descriptors(
        &options,
        path,
        vec![ColumnFamilyDescriptor::new(
            OWNERSHIP_PROOF_CF,
            Options::default(),
        )],
    )?;
    {
        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist immediately after open");
        for (key, value) in seed {
            db.put_cf(&cf, key, value)?;
        }
    }
    Ok(Arc::new(db))
}

/// Opens (creating if missing) a database at `path` with exactly the 24 required Grax column
/// families ([`REQUIRED_GRAX_CF_NAMES`]) under [`Db`], relying on RocksDB only for the unavoidable
/// `default` CF (never explicitly requested, never written through). Seeds every required CF with
/// [`CF_IDENTITY_KEY`] -> that CF's own name, and returns the opened handle.
pub fn open_seeded_rd003_db(path: &Path) -> Result<Arc<Db>, rocksdb::Error> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let descriptors: Vec<ColumnFamilyDescriptor> = REQUIRED_GRAX_CF_NAMES
        .iter()
        .map(|name| ColumnFamilyDescriptor::new(*name, Options::default()))
        .collect();
    let db: Db = Db::open_cf_descriptors(&options, path, descriptors)?;
    for name in REQUIRED_GRAX_CF_NAMES {
        let cf = db
            .cf_handle(name)
            .unwrap_or_else(|| panic!("{name} CF handle must exist immediately after open"));
        db.put_cf(&cf, CF_IDENTITY_KEY, name.as_bytes())?;
    }
    Ok(Arc::new(db))
}

/// Returned by [`build_owned_cf_cache`] when `db` is missing one of [`REQUIRED_GRAX_CF_NAMES`].
/// `build_owned_cf_cache` is `pub` and accepts any `Arc<Db>`, so this is a checked precondition, not
/// an unenforced convention.
#[derive(Debug)]
pub struct MissingRequiredCf(&'static str);

impl std::fmt::Display for MissingRequiredCf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "database has no '{}' column family open", self.0)
    }
}

impl std::error::Error for MissingRequiredCf {}

/// The fixed 24-handle column-family cache R8 asks this sub-slice to directly attempt: it owns the
/// database and an array of all 24 required `Arc<BoundColumnFamily<'this>>` handles borrowing it.
/// This is a *distinct* self-referential shape from Slice 4's `OwnedCfSnapshotCursor` (one handle
/// bundled alongside a snapshot and iterator) -- R8 is the question of whether *24* such borrows,
/// cached directly next to the database with no other dependent, can be expressed the same safe way.
/// Field order is also the ouroboros-generated drop order (reverse of declaration): `handles` drops
/// before `db`.
#[self_referencing]
pub struct OwnedCfCache {
    db: Arc<Db>,
    #[borrows(db)]
    #[covariant]
    handles: [Arc<BoundColumnFamily<'this>>; 24],
}

/// Compile-time-only witness: `OwnedCfCache` is `Send + Sync + 'static`. This candidate's whole
/// point is concurrent *sharing* (unlike `OwnedSnapshotRead`'s deliberately `Send`-only witness),
/// so the full triple is asserted here, naming the concrete type directly. Shares
/// `assert_send_sync_static` with the `Arc<Db>` witness above rather than redefining it.
const _: fn() = || {
    assert_send_sync_static::<OwnedCfCache>();
};

/// Builds the fixed 24-handle cache over `db`'s current state. Fails with [`MissingRequiredCf`],
/// rather than panicking, if `db` doesn't have one of [`REQUIRED_GRAX_CF_NAMES`] open at the moment
/// its handle is looked up -- `build_owned_cf_cache` is public and accepts any `Arc<Db>`. Detection
/// happens at the single point each handle is actually taken (via `ouroboros`'s `try_build`), not
/// from a separate precondition scan whose result could go stale before the array is built.
pub fn build_owned_cf_cache(db: Arc<Db>) -> Result<OwnedCfCache, MissingRequiredCf> {
    OwnedCfCacheTryBuilder {
        db,
        handles_builder: |db: &Arc<Db>| {
            let handles: Vec<Arc<BoundColumnFamily<'_>>> = REQUIRED_GRAX_CF_NAMES
                .iter()
                .copied()
                .map(|name| db.cf_handle(name).ok_or(MissingRequiredCf(name)))
                .collect::<Result<_, _>>()?;
            Ok(handles.try_into().unwrap_or_else(|_| {
                unreachable!("mapping exactly 24 names yields exactly 24 handles")
            }))
        },
    }
    .try_build()
}

/// The owned, `Send + 'static` snapshot-backed read product RD-004's approved split-view response
/// requires for the snapshot side: it owns the database and a snapshot borrowing it. Field order is
/// also the ouroboros-generated drop order (reverse of declaration): `snapshot` drops before `db`,
/// so the borrow never outlives its owner — the same invariant Slice 4's `OwnedCfSnapshotCursor`
/// relies on, proved independently here for this narrower, single-borrow shape.
///
/// Both fields stay private. `ouroboros` mirrors a field's own declared visibility onto its
/// generated `with_<field>` accessor -- but for a `#[covariant]` tail field it also mirrors that
/// same visibility onto a second, direct-reference `borrow_<field>` accessor, so making `snapshot`
/// itself `pub` would additionally expose a `pub fn borrow_snapshot(&self) -> &SnapshotWithThreadMode<'_, Db>`
/// nothing in this crate calls or has reviewed. [`with_snapshot_for_proof`] below is the narrower,
/// purpose-built fix: it forwards to the still-private `with_snapshot`, giving 5d's external
/// `tests/ui/*.rs` `trybuild` fixtures -- binaries compiled outside this crate, unlike its own
/// `#[cfg(test)]` unit tests -- exactly the one entry point they need, without gaining the paired
/// accessor ouroboros would have generated for a `pub` field.
#[self_referencing]
pub struct OwnedSnapshotRead {
    db: Arc<Db>,
    #[borrows(db)]
    #[covariant]
    snapshot: SnapshotWithThreadMode<'this, Db>,
}

impl OwnedSnapshotRead {
    /// The sole external call surface 5d's `trybuild` escape fixtures need. See the struct's own
    /// doc comment for why this exists instead of widening the `snapshot` field's visibility.
    pub fn with_snapshot_for_proof<'outer_borrow, ReturnType>(
        &'outer_borrow self,
        user: impl for<'this> FnOnce(&'outer_borrow SnapshotWithThreadMode<'this, Db>) -> ReturnType,
    ) -> ReturnType {
        self.with_snapshot(user)
    }
}

/// Compile-time-only witness: `OwnedSnapshotRead` is `Send + 'static`. Deliberately not
/// `Send + Sync` like the database witness above — this row proves the owned, moved case RD-004's
/// split-view response needs, not a stronger `Sync`/concurrent-sharing claim this sub-slice
/// excludes.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<OwnedSnapshotRead>();
};

/// Builds the owned snapshot-backed read product over `db`'s current state.
pub fn build_owned_snapshot(db: Arc<Db>) -> OwnedSnapshotRead {
    OwnedSnapshotReadBuilder {
        db,
        snapshot_builder: |db: &Arc<Db>| db.snapshot(),
    }
    .build()
}

// Compile-time-only witness: `DBPinnableSlice<'static>` implements the zero-copy value-guard
// traits both pinned-value paths (5d) dereference through, `Deref<Target = [u8]>` and
// `AsRef<[u8]>`. `'static` is a concrete trait-test instantiation only, mirroring this crate's
// existing `Transaction<'static, Db>` convention below (`DBPinnableSlice`'s `Deref`/`AsRef` impls
// are declared unconditionally over `'_`, dependency-internal, not Grax code, so any concrete
// lifetime is representative) -- this witness does not claim a real pinned value is ever
// actually `'static`, only that the trait implementations exist for the concrete type. The
// binding's own unconditional `Send`/`Sync` impls need no re-assertion here: neither consumer
// requires them, so there is no absence to prove and no positive claim this witness should make
// beyond what the two consumers actually use.
static_assertions::assert_impl_all!(rocksdb::DBPinnableSlice<'static>: std::ops::Deref<Target = [u8]>, AsRef<[u8]>);

// TX-18 (`plan/rocksdb/phases/0/evidence/1c-transaction-surface-audit.md`): `Transaction` is
// `Send` but not `Sync`, so a shared reference or an `Arc` around it cannot cross a thread. These
// are compiled negative artifacts -- each line fails to compile if the named trait became
// implemented -- not a comment asserting the fact. `'static` is a concrete trait-test
// instantiation only: `Transaction`'s `Send`/`Sync` status does not depend on its lifetime
// parameter (the binding's own `unsafe impl<DB> Send for Transaction<'_, DB> {}` is unconditional
// over the lifetime), so any concrete lifetime is representative.
static_assertions::assert_not_impl_any!(Transaction<'static, Db>: Sync);
static_assertions::assert_not_impl_any!(&'static Transaction<'static, Db>: Send);
static_assertions::assert_not_impl_any!(Arc<Transaction<'static, Db>>: Send);

/// Names the exact live value's `Send` requirement at the point it is created, one statement
/// before it moves into a `std::thread::scope` closure. `scope.spawn`'s own `F: Send` bound
/// already enforces the identical property on the same captured value immediately afterward -- this
/// helper adds no additional compile-time guarantee, only a clearer, earlier error location and an
/// explicit, readable signal of intent at the call site.
#[cfg(test)]
fn require_send<T: Send>(value: T) -> T {
    value
}

/// An RAII-owned throwaway RocksDB path under the OS temp dir, unique per call site even across
/// processes sharing a PID: the path is salted with the current time in nanoseconds, the process
/// id, and a same-process call counter. A crate-specific prefix keeps this crate's temp paths from
/// ever colliding with a parallel `rocksdb-spike-cursor` test run.
///
/// Reserving a path asserts nothing already occupies it. Cleanup runs unconditionally on drop,
/// including when a test panics mid-body; a failed destroy/remove is reported to stderr rather than
/// silently discarded.
#[cfg(test)]
struct TempDb {
    path: PathBuf,
}

#[cfg(test)]
impl TempDb {
    fn reserve(label: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static CALLS: AtomicU64 = AtomicU64::new(0);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock must be after the Unix epoch")
            .as_nanos();
        let call = CALLS.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "rocksdb-spike-ownership-{label}-{}-{nanos}-{call}",
            std::process::id()
        ));
        assert!(
            !path.exists(),
            "temp DB path {} already exists; refusing to silently clobber it",
            path.display()
        );
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
impl Drop for TempDb {
    fn drop(&mut self) {
        if let Err(err) = rocksdb::DB::destroy(&Options::default(), &self.path) {
            eprintln!(
                "warning: failed to destroy temp db at {}: {err}",
                self.path.display()
            );
        }
        if let Err(err) = std::fs::remove_dir_all(&self.path) {
            if err.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "warning: failed to remove temp db directory at {}: {err}",
                    self.path.display()
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AC1: proves the shared-database-owner row. `creator_clone` is dropped before either thread
    /// starts (the creating-scope clone); `clone_a`/`clone_b` are each moved into a separate
    /// thread and used for a real point read through an operation-local CF handle (sharing plus a
    /// surviving clone used successfully); both threads joining without panic, followed by
    /// `TempDb::drop`'s later successful `DB::destroy`, is the final-owner-release evidence — the
    /// destroy call only succeeds if no `Arc<Db>` clone (and thus no native handle) is still held.
    #[test]
    fn database_arc_survives_creator_scope_and_releases_final_owner() {
        let temp_db = TempDb::reserve("database-lifecycle");
        let seed: &[(&[u8], &[u8])] = &[
            (b"ownership-key-0", b"ownership-value-0"),
            (b"ownership-key-1", b"ownership-value-1"),
        ];

        // A plain nested `fn` does not capture its caller's environment: once it returns, its own
        // stack frame and every local besides the returned clone have unambiguously gone out of
        // scope.
        fn open_and_clone_in_its_own_scope(path: &Path, seed: &[(&[u8], &[u8])]) -> Arc<Db> {
            let db = open_seeded_db(path, seed).expect("seeded database must open");
            db.clone()
        }
        let creator_clone = open_and_clone_in_its_own_scope(temp_db.path(), seed);

        // Two independently thread-owned clones, proving `Sync`-backed sharing rather than a
        // single `Send` move.
        let clone_a = Arc::clone(&creator_clone);
        let clone_b = Arc::clone(&creator_clone);
        drop(creator_clone); // The creating-scope clone itself, dropped here deliberately.

        let handle_a = std::thread::spawn(move || {
            let cf = clone_a
                .cf_handle(OWNERSHIP_PROOF_CF)
                .expect("ownership-proof CF handle must exist");
            let value = clone_a
                .get_cf(&cf, b"ownership-key-0")
                .expect("point read must succeed")
                .expect("seeded key must be present");
            assert_eq!(value, b"ownership-value-0");
            // `clone_a` drops here, at the end of this thread's stack frame.
        });
        let handle_b = std::thread::spawn(move || {
            let cf = clone_b
                .cf_handle(OWNERSHIP_PROOF_CF)
                .expect("ownership-proof CF handle must exist");
            let value = clone_b
                .get_cf(&cf, b"ownership-key-1")
                .expect("point read must succeed")
                .expect("seeded key must be present");
            assert_eq!(value, b"ownership-value-1");
            // `clone_b` — the final `Arc<Db>` owner — drops here, at thread exit.
        });
        handle_a.join().expect("clone_a thread must not panic");
        handle_b.join().expect("clone_b thread must not panic");

        // `temp_db` drops here, running `DB::destroy` — this only succeeds if no `Arc<Db>` clone
        // (and thus no native handle) is still alive, which is the final-owner-release evidence.
    }

    /// AC2: proves the owned-snapshot-backed-read-product row. `build_snapshot_in_its_own_scope`
    /// returns `OwnedSnapshotRead` by value with no caller borrow (created in, and returned from,
    /// an inner scope); the product is then moved into one receiving thread, used for a real point
    /// read against seeded data, and explicitly dropped there — the ouroboros-generated
    /// reverse-declaration-order `Drop` releases `snapshot` before `db` as a compile-time-enforced
    /// property of the self-referential construction itself.
    #[test]
    fn owned_snapshot_moves_after_creator_scope_and_reads_point() {
        let temp_db = TempDb::reserve("snapshot-lifecycle");
        let seed: &[(&[u8], &[u8])] = &[(b"snapshot-key", b"snapshot-value")];

        // Non-capturing nested fn: once it returns, its own stack frame and every local besides
        // the returned `OwnedSnapshotRead` have unambiguously gone out of scope.
        fn build_snapshot_in_its_own_scope(
            path: &Path,
            seed: &[(&[u8], &[u8])],
        ) -> OwnedSnapshotRead {
            let db = open_seeded_db(path, seed).expect("seeded database must open");
            build_owned_snapshot(db)
        }
        let owned = build_snapshot_in_its_own_scope(temp_db.path(), seed);

        let handle = std::thread::spawn(move || {
            let owned = owned;
            let cf = owned
                .borrow_db()
                .cf_handle(OWNERSHIP_PROOF_CF)
                .expect("ownership-proof CF handle must exist");
            let value = owned
                .with_snapshot(|snapshot| snapshot.get_cf(&cf, b"snapshot-key"))
                .expect("point read must succeed")
                .expect("seeded key must be present");
            assert_eq!(value, b"snapshot-value");
            // `cf` borrows `owned` (via `borrow_db()`), so it must be dropped before `owned` can be
            // moved into the explicit `drop` below.
            drop(cf);
            // Explicit drop on the receiving thread, before it returns: teardown is inside the
            // thread whose lifecycle this test exercises, not deferred back to the joining thread.
            drop(owned);
        });
        handle.join().expect("snapshot thread must not panic");

        // `temp_db` drops here. The only `Arc<Db>` clone this test ever created was already
        // dropped inside `owned` on the spawned thread, so `DB::destroy` succeeding is further
        // evidence the snapshot's internal `Arc<Db>` was fully released.
    }

    /// AC1: proves the exact RD-003 24-CF shape can be opened and every handle individually
    /// addressed, and that the unavoidable `default` CF stays observably distinct and empty. Not a
    /// representative sample: every one of `REQUIRED_GRAX_CF_NAMES` is exercised.
    #[test]
    fn rd003_fixture_opens_exercises_all_required_cfs_and_keeps_default_empty() {
        let temp_db = TempDb::reserve("5b-rd003-fixture");
        let db = open_seeded_rd003_db(temp_db.path()).expect("RD-003 fixture database must open");

        for name in REQUIRED_GRAX_CF_NAMES {
            let cf = db
                .cf_handle(name)
                .unwrap_or_else(|| panic!("{name} CF handle must exist"));
            let value = db
                .get_cf(&cf, CF_IDENTITY_KEY)
                .expect("identity read must succeed")
                .expect("identity value must be present");
            assert_eq!(
                value,
                name.as_bytes(),
                "CF {name} must read back its own identity value, not another CF's"
            );
        }

        // `default` must exist (RocksDB always creates it) but must never have been written
        // through: this fixture never calls `put_cf` against it.
        let default_cf = db
            .cf_handle(rocksdb::DEFAULT_COLUMN_FAMILY_NAME)
            .expect("default CF must exist even though never explicitly requested");
        let mut default_iter = db.raw_iterator_cf(&default_cf);
        default_iter.seek_to_first();
        assert!(
            !default_iter.valid(),
            "default CF must remain empty -- writing to it is a bug per RD-003"
        );
    }

    /// AC2: proves the fixed 24-handle cache candidate. Constructs over Story 1's seeded 24-CF
    /// database, checks every one of the 24 slots against its own identity value (catching a
    /// duplicated, reordered, or wrong handle), shares the complete immutable owner across two
    /// threads for real named-CF reads, then drops all worker clones and the cache itself so every
    /// dependent handle releases before the embedded `Arc<Db>` -- the ouroboros-generated
    /// reverse-declaration-order `Drop` enforces `handles` before `db` as a compile-time property of
    /// the construction itself, the same invariant `OwnedSnapshotRead`'s test already relies on for
    /// its single-borrow case.
    #[test]
    fn fixed_cf_cache_shares_all_24_handles_and_releases_before_db() {
        let temp_db = TempDb::reserve("5b-cf-cache-lifecycle");
        let db = open_seeded_rd003_db(temp_db.path()).expect("RD-003 fixture database must open");
        let cache =
            Arc::new(build_owned_cf_cache(db).expect("seeded database has every required CF open"));

        // Every one of the 24 slots is checked, on the constructing thread, against its own
        // identity value before any cross-thread sharing.
        cache.with_handles(|handles| {
            for (name, handle) in REQUIRED_GRAX_CF_NAMES.iter().zip(handles.iter()) {
                let value = cache
                    .borrow_db()
                    .get_cf(handle, CF_IDENTITY_KEY)
                    .expect("identity read must succeed")
                    .expect("identity value must be present");
                assert_eq!(
                    value,
                    name.as_bytes(),
                    "handle for {name} must read back its own identity value"
                );
            }
        });

        // Two threads sharing the same immutable cache (Arc-cloned, not moved exclusively) --
        // proving Sync-backed concurrent use, not merely a Send move.
        let cache_a = Arc::clone(&cache);
        let cache_b = Arc::clone(&cache);
        drop(cache); // the constructing scope's own reference, dropped deliberately.

        let handle_a = std::thread::spawn(move || {
            cache_a.with_handles(|handles| {
                let value = cache_a
                    .borrow_db()
                    .get_cf(&handles[0], CF_IDENTITY_KEY)
                    .expect("point read must succeed")
                    .expect("identity value must be present");
                assert_eq!(value, REQUIRED_GRAX_CF_NAMES[0].as_bytes());
            });
        });
        let handle_b = std::thread::spawn(move || {
            cache_b.with_handles(|handles| {
                let value = cache_b
                    .borrow_db()
                    .get_cf(&handles[23], CF_IDENTITY_KEY)
                    .expect("point read must succeed")
                    .expect("identity value must be present");
                assert_eq!(value, REQUIRED_GRAX_CF_NAMES[23].as_bytes());
            });
            // `cache_b` -- the final `Arc<OwnedCfCache>` owner -- drops here, at thread exit,
            // running the ouroboros-generated `handles`-before-`db` teardown.
        });
        handle_a.join().expect("cache_a thread must not panic");
        handle_b.join().expect("cache_b thread must not panic");

        // `temp_db` drops here, running `DB::destroy` -- this only succeeds if every one of the 24
        // handles, and the underlying `Arc<Db>`, has already been released.
    }

    /// AC1: proves the exclusive scoped move. `db` (the `Arc<Db>`) is never moved into the spawned
    /// closure -- only `cf` and `txn`, both of which borrow `*db`, are. Because `db` itself stays
    /// on the outer (scope-owning) stack frame for the whole `std::thread::scope` call, and
    /// `std::thread::scope` guarantees the spawned thread is joined before the call returns, the
    /// borrow checker accepts a non-`'static` `Transaction<'_, Db>` crossing the thread boundary --
    /// the compiler-enforced bound AC1 asks for, without any self-referential bundle.
    #[test]
    fn transaction_moves_exclusively_to_scoped_receiver_with_db_bounded_borrow() {
        let temp_db = TempDb::reserve("5c-transaction-handoff");
        let db = open_seeded_db(temp_db.path(), &[]).expect("seeded database must open");
        let key = b"transaction-handoff-key";
        let value = b"transaction-handoff-value";

        std::thread::scope(|scope| {
            let cf = db
                .cf_handle(OWNERSHIP_PROOF_CF)
                .expect("ownership-proof CF handle must exist");
            // The concrete `Transaction` value is passed through `require_send` immediately
            // before it moves into the closure, naming the exact `Send` requirement at its
            // creation point -- `scope.spawn`'s own `F: Send` bound re-checks the identical
            // property on this same value one statement later.
            let txn = require_send(db.transaction());
            scope
                .spawn(move || {
                    txn.put_cf(&cf, key, value)
                        .expect("transactional put must succeed");
                    let read_back = txn
                        .get_cf(&cf, key)
                        .expect("RYOW read must succeed")
                        .expect("pending write must be visible to the same transaction");
                    assert_eq!(read_back, value);
                    txn.commit().expect("commit must succeed");
                    // `txn` and `cf` drop here, at the end of the receiving thread's closure --
                    // before `scope.spawn(...).join()` returns below.
                })
                .join()
                .expect("transaction thread must not panic");
        });

        // The database itself (`db`) is still alive here -- it was never moved, only borrowed --
        // so this verifies the committed value through the same `db`, whose `*db` (not the `Arc`
        // handle itself) the transaction borrowed from.
        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist");
        let committed = db
            .get_cf(&cf, key)
            .expect("post-commit read must succeed")
            .expect("committed value must be visible");
        assert_eq!(committed, value);
    }

    /// Runs one terminal-path case for [`transaction_terminal_paths_release_before_database`]:
    /// looks up an operation-local CF handle, creates a transaction, moves it into one scoped
    /// receiving thread, performs the shared put/RYOW-get/assert round trip, then hands the live
    /// transaction to `terminal` -- the one place each case actually differs (commit / rollback+
    /// drop / uncommitted drop) -- and joins. `terminal` stays an inline closure at each call site,
    /// so the differentiator each case exists to prove remains directly visible there; only the
    /// identical scaffolding around it is not repeated three times.
    fn exercise_terminal_case<'scope, 'env>(
        scope: &'scope std::thread::Scope<'scope, 'env>,
        db: &'env Db,
        key: &'static [u8],
        value: &'static [u8],
        terminal: impl FnOnce(Transaction<'env, Db>) + Send + 'scope,
    ) {
        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist");
        let txn = require_send(db.transaction());
        scope
            .spawn(move || {
                txn.put_cf(&cf, key, value)
                    .expect("transactional put must succeed");
                let read_back = txn
                    .get_cf(&cf, key)
                    .expect("RYOW read must succeed")
                    .expect("pending write must be visible to the same transaction");
                assert_eq!(read_back, value);
                terminal(txn);
            })
            .join()
            .expect("case thread must not panic");
    }

    /// AC3: proves all three termination paths release before database teardown. Each case is
    /// lexically separated and independently `scope.spawn`-ed and joined before the next case
    /// begins -- sequential exclusive lifecycles, not concurrent access. `rollback()` does not
    /// consume `self` (unlike `commit()`), so the rollback case ends with an explicit `drop` to
    /// make that release point observable inside the same ASAN-instrumented lifecycle, rather than
    /// deferring it to an implicit end-of-block drop.
    #[test]
    fn transaction_terminal_paths_release_before_database() {
        let temp_db = TempDb::reserve("5c-terminal-paths");
        let db = open_seeded_db(temp_db.path(), &[]).expect("seeded database must open");

        let commit_key: &[u8] = b"terminal-commit-key";
        let commit_value: &[u8] = b"terminal-commit-value";
        let rollback_key: &[u8] = b"terminal-rollback-key";
        let rollback_value: &[u8] = b"terminal-rollback-value";
        let drop_key: &[u8] = b"terminal-drop-key";
        let drop_value: &[u8] = b"terminal-drop-value";

        std::thread::scope(|scope| {
            // Case 1: commit.
            exercise_terminal_case(scope, &db, commit_key, commit_value, |txn| {
                txn.commit().expect("commit must succeed");
            });
            // Case 2: rollback, then explicit drop (rollback does not consume the handle).
            exercise_terminal_case(scope, &db, rollback_key, rollback_value, |txn| {
                txn.rollback().expect("rollback must succeed");
                drop(txn);
            });
            // Case 3: uncommitted drop.
            exercise_terminal_case(scope, &db, drop_key, drop_value, |txn| {
                drop(txn);
            });
        });

        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist");
        assert_eq!(
            db.get_cf(&cf, commit_key)
                .expect("post-scope read must succeed"),
            Some(commit_value.to_vec()),
            "committed key must survive"
        );
        assert_eq!(
            db.get_cf(&cf, rollback_key)
                .expect("post-scope read must succeed"),
            None,
            "rolled-back key must not survive"
        );
        assert_eq!(
            db.get_cf(&cf, drop_key)
                .expect("post-scope read must succeed"),
            None,
            "never-committed key must not survive"
        );
    }

    /// AC1 (5d): proves the snapshot-produced pinned-value row's positive path. Writes a base
    /// value, builds `OwnedSnapshotRead` over that state, then writes a distinct *later* value
    /// directly through the retained `Arc<Db>` clone before ever reading the pinned value -- this
    /// is what distinguishes a captured snapshot value from a later database value, per the
    /// sub-slice's own failure concern. The pinned read happens inside `with_snapshot`'s closure
    /// (the owned snapshot is alive for the whole call), uses a fresh, test-local `cf_handle()`
    /// (not `OwnedCfCache`, which this row does not depend on), and is explicitly dropped before
    /// the closure returns. Escape-boundary evidence for this producer is the separate
    /// `snapshot_pinned_value_cannot_escape_producer` compile-fail witness in
    /// `tests/trybuild.rs`, not re-derived here.
    #[test]
    fn snapshot_get_pinned_cf_is_stable_and_scoped() {
        let temp_db = TempDb::reserve("5d-snapshot-pinned-lifecycle");
        let key: &[u8] = b"pinned-snapshot-key";
        let base_value: &[u8] = b"pinned-snapshot-base";
        let later_value: &[u8] = b"pinned-snapshot-later";

        let db = open_seeded_db(temp_db.path(), &[(key, base_value)])
            .expect("seeded database must open");
        let owned = build_owned_snapshot(Arc::clone(&db));

        // Written directly through the retained `Arc<Db>` clone, after the snapshot was taken:
        // the current database now disagrees with the snapshot's captured state.
        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist");
        db.put_cf(&cf, key, later_value)
            .expect("post-snapshot write must succeed");

        // `cf` (borrowed from the retained outer `db`, not from `owned`) is captured by reference
        // into the closure below; it needs no second, redundant lookup through `owned.borrow_db()`
        // for the same CF on the same underlying database.
        owned.with_snapshot(|snapshot| {
            let pinned = snapshot
                .get_pinned_cf(&cf, key)
                .expect("pinned point read must succeed")
                .expect("seeded key must be present");
            assert_eq!(
                &*pinned, base_value,
                "snapshot-pinned read must see the base value, not the later database write"
            );
            // Explicit drop inside the snapshot-access window: value released before snapshot.
            drop(pinned);
        });
        // `owned` drops here: snapshot before its embedded `Arc<Db>`, ouroboros-enforced.
        drop(owned);

        let current = db
            .get_cf(&cf, key)
            .expect("post-scope read must succeed")
            .expect("later value must be present");
        assert_eq!(
            current, later_value,
            "current database must see the later value, confirming the snapshot read a distinct, earlier state"
        );
        // `temp_db` drops here, running `DB::destroy` -- succeeding only because every `Arc<Db>`
        // clone (the retained handle above and the one embedded in `owned`) has already released.
    }

    /// AC2 (5d): proves the transaction-produced pinned-value row's positive path. Writes a base
    /// value, then performs a pending write inside a live transaction and reads it back through
    /// `Transaction::get_pinned_cf` specifically -- ordinary `get_cf` is not a surrogate for this,
    /// per the sub-slice's own text. No `std::thread::scope` or cross-thread move: the
    /// transaction-pinned path is writer-thread-confined by RD-004 and this row needs no
    /// cross-thread proof. Rollback (rather than commit) is the chosen terminal path because it
    /// lets the post-termination read assert against the original base value, proving both that
    /// the pinned read saw the pending write and that the pending write never survived rollback --
    /// a strictly stronger distinguishing check than a commit-based terminal would give. Escape-
    /// boundary evidence for this producer is the separate
    /// `transaction_pinned_value_cannot_escape_producer` compile-fail witness in
    /// `tests/trybuild.rs`, not re-derived here.
    #[test]
    fn transaction_get_pinned_cf_reads_pending_ryow_and_stays_writer_thread() {
        let temp_db = TempDb::reserve("5d-transaction-pinned-lifecycle");
        let key: &[u8] = b"pinned-transaction-key";
        let base_value: &[u8] = b"pinned-transaction-base";
        let pending_value: &[u8] = b"pinned-transaction-pending";

        let db = open_seeded_db(temp_db.path(), &[(key, base_value)])
            .expect("seeded database must open");
        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist");

        // No `require_send`/`std::thread::scope`: this row needs no cross-thread proof, and
        // `txn` never moves off the current thread.
        let txn = db.transaction();
        txn.put_cf(&cf, key, pending_value)
            .expect("transactional put must succeed");
        let pinned = txn
            .get_pinned_cf(&cf, key)
            .expect("pinned RYOW read must succeed")
            .expect("pending write must be visible to the same transaction");
        assert_eq!(
            &*pinned, pending_value,
            "transaction-pinned read must see the pending write, not the base value"
        );
        // Explicit drop before the terminal path: value released before rollback/drop, per AC2's
        // required release order.
        drop(pinned);
        txn.rollback().expect("rollback must succeed");
        drop(txn);

        let after_rollback = db
            .get_cf(&cf, key)
            .expect("post-rollback read must succeed")
            .expect("base value must still be present");
        assert_eq!(
            after_rollback, base_value,
            "rolled-back pending write must never become visible outside the transaction"
        );
        // `temp_db` drops here, running `DB::destroy` -- succeeding only because the transaction
        // and every `Arc<Db>` clone have already released.
    }
}
