#![forbid(unsafe_code)]

//! Phase 0, Slice 4, sub-slice 4a: owned CF snapshot-cursor feasibility.
//!
//! Throwaway evidence only (see `plan/rocksdb/phases/0/phase-0-slice-4-sub-slices.md`, section
//! 4a). This crate is excluded from the root workspace and introduces no production API.

use ouroboros::self_referencing;
use rocksdb::{
    BoundColumnFamily, ColumnFamilyDescriptor, DBRawIteratorWithThreadMode, MultiThreaded,
    OptimisticTransactionDB, Options, SnapshotWithThreadMode,
};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::Arc;

type Db = OptimisticTransactionDB<MultiThreaded>;

/// The one column family every test in this crate seeds and reads through. Distinct from
/// `spikes/rocksdb-spike/runtime`'s `"qualification"` CF so nothing here is confused with
/// sub-slice 1b's build-qualification evidence.
pub const CURSOR_PROOF_CF: &str = "cursor-proof";

/// The owned, `Send + 'static` snapshot cursor RD-006 requires: it owns the database, a
/// snapshot borrowing it, the named column family's handle also borrowing it, and a raw
/// iterator borrowing *both* the snapshot and the CF handle.
///
/// The field order is also the ouroboros-generated drop order (reverse of declaration): `iter`
/// drops before `cf` and `snapshot`, which drop before `db` — the ordering RD-006's trap
/// depends on, since `SnapshotWithThreadMode::raw_iterator_cf`'s own signature does not tie the
/// returned iterator's lifetime to the CF-handle argument (checked against the vendored
/// `rocksdb-0.25.0/src/snapshot.rs`: it elides to `&self`'s lifetime only).
#[self_referencing]
pub struct OwnedCfSnapshotCursor {
    db: Arc<Db>,
    #[borrows(db)]
    #[covariant]
    snapshot: SnapshotWithThreadMode<'this, Db>,
    #[borrows(db)]
    #[covariant]
    cf: Arc<BoundColumnFamily<'this>>,
    #[borrows(snapshot, cf)]
    #[not_covariant]
    iter: DBRawIteratorWithThreadMode<'this, Db>,
}

/// Compile-time-only witness: `OwnedCfSnapshotCursor` is `Send + 'static`. Checked on every build
/// of this crate (not gated behind `#[cfg(test)]`) and names the concrete type directly — a
/// generic, uninvoked assertion helper would prove nothing.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<OwnedCfSnapshotCursor>();
};

/// Returned by [`build_cursor`] when `db` doesn't have [`CURSOR_PROOF_CF`] open. `build_cursor`
/// is `pub`, so nothing in the type system otherwise guarantees its caller used
/// [`open_seeded_db`] (the only producer that creates that CF); returning this instead of
/// panicking keeps that assumption a checked precondition instead of a prose one.
#[derive(Debug)]
pub struct MissingCursorProofCf;

impl std::fmt::Display for MissingCursorProofCf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "database has no '{CURSOR_PROOF_CF}' column family open")
    }
}

impl std::error::Error for MissingCursorProofCf {}

/// Opens (creating if missing) a database at `path` with exactly one column family,
/// [`CURSOR_PROOF_CF`], writes every `(key, value)` pair in `seed` into that CF, and returns the
/// opened handle.
pub fn open_seeded_db(path: &Path, seed: &[(&[u8], &[u8])]) -> Result<Arc<Db>, rocksdb::Error> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let db: Db = Db::open_cf_descriptors(
        &options,
        path,
        vec![ColumnFamilyDescriptor::new(
            CURSOR_PROOF_CF,
            Options::default(),
        )],
    )?;
    {
        let cf = db
            .cf_handle(CURSOR_PROOF_CF)
            .expect("cursor-proof CF handle must exist immediately after open");
        for (key, value) in seed {
            db.put_cf(&cf, key, value)?;
        }
    }
    Ok(Arc::new(db))
}

/// Builds the owned CF snapshot cursor over `db`'s current state via [`CURSOR_PROOF_CF`].
///
/// Fails with [`MissingCursorProofCf`], rather than panicking, if `db` wasn't opened with that
/// column family — `build_cursor` is public and accepts any `Arc<Db>`, so this is a checked
/// precondition, not an unenforced convention.
pub fn build_cursor(db: Arc<Db>) -> Result<OwnedCfSnapshotCursor, MissingCursorProofCf> {
    if db.cf_handle(CURSOR_PROOF_CF).is_none() {
        return Err(MissingCursorProofCf);
    }
    Ok(OwnedCfSnapshotCursorBuilder {
        db,
        snapshot_builder: |db: &Arc<Db>| db.snapshot(),
        cf_builder: |db: &Arc<Db>| {
            db.cf_handle(CURSOR_PROOF_CF)
                .expect("checked to exist immediately above")
        },
        iter_builder: |snapshot, cf| snapshot.raw_iterator_cf(cf),
    }
    .build())
}

/// An RAII-owned throwaway RocksDB path under the OS temp dir, unique per call site even across
/// processes sharing a PID (a real hazard in CI/containers with reset PID namespaces): the path
/// is salted with the current time in nanoseconds in addition to the process id, and a
/// same-process call counter guards against two calls in the same nanosecond.
///
/// Reserving a path asserts nothing already occupies it — a pre-existing directory at a
/// supposedly fresh, uniquely-salted path is itself a sign something is wrong (a genuine
/// collision, or debris from a bug), not something to silently clobber and rebuild over,
/// matching the sibling build-qualification probe's (`spikes/rocksdb-spike/src/main.rs`)
/// "must not already exist" contract instead of inverting it.
///
/// Cleanup runs unconditionally on drop, including when a test panics mid-body, so a failing
/// assertion no longer leaks the directory. A failed destroy/remove is reported to stderr
/// (visible in `cargo test`'s captured output on failure) rather than silently discarded, since
/// panicking inside `Drop` during an already-unwinding panic would abort the process instead of
/// reporting the original failure.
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
            "rocksdb-spike-cursor-{label}-{}-{nanos}-{call}",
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

    #[test]
    fn construction_over_real_cf_data() {
        let temp_db = TempDb::reserve("construction");

        let db = open_seeded_db(temp_db.path(), &[(b"cursor-key", b"cursor-value")])
            .expect("seeded database must open");
        // Sentinel: a different value under the identical key in the default CF. If the cursor
        // were ever built over the default CF instead of CURSOR_PROOF_CF, this test would still
        // read a value, but the wrong one — that is what the assertion below catches.
        db.put(b"cursor-key", b"default-cf-value")
            .expect("default-CF sentinel write must succeed");

        let mut cursor = build_cursor(db).expect("seeded database has cursor-proof CF open");
        cursor.with_iter_mut(|iter| {
            iter.seek_to_first();
            assert!(iter.valid(), "cursor must see the seeded CF entry");
            assert_eq!(iter.key(), Some(b"cursor-key".as_slice()));
            assert_eq!(
                iter.value(),
                Some(b"cursor-value".as_slice()),
                "cursor must read cursor-proof CF's value, not the default CF's sentinel"
            );
            iter.next();
            assert!(
                !iter.valid(),
                "only one entry was seeded into cursor-proof CF"
            );
        });

        drop(cursor);
    }

    #[test]
    fn t2_lifecycle_cross_thread_after_scope_exit() {
        let temp_db = TempDb::reserve("t2-lifecycle");

        // Several entries, fully drained on the receiving thread, rather than a single-entry
        // read-and-stop — a deliberately more adversarial trigger for `next()` boundary handling
        // and for any ASAN-visible use-after-free than a minimal one-entry case would be.
        let seed: &[(&[u8], &[u8])] = &[
            (b"lifecycle-key-0", b"lifecycle-value-0"),
            (b"lifecycle-key-1", b"lifecycle-value-1"),
            (b"lifecycle-key-2", b"lifecycle-value-2"),
            (b"lifecycle-key-3", b"lifecycle-value-3"),
        ];

        // A plain nested `fn` does not capture its caller's environment, so calling it and
        // receiving its return value is exactly like calling any ordinary function: once it
        // returns, its own stack frame and every local it held besides the returned cursor have
        // unambiguously gone out of scope. This makes "the creating scope has exited" a literal,
        // inspectable fact about this test's control flow.
        fn construct_cursor_in_its_own_scope(
            path: &Path,
            seed: &[(&[u8], &[u8])],
        ) -> OwnedCfSnapshotCursor {
            let db = open_seeded_db(path, seed).expect("seeded database must open");
            build_cursor(db).expect("seeded database has cursor-proof CF open")
        }
        let cursor = construct_cursor_in_its_own_scope(temp_db.path(), seed);

        let handle = std::thread::spawn(move || {
            let mut cursor = cursor;
            let mut observed = Vec::new();
            cursor.with_iter_mut(|iter| {
                iter.seek_to_first();
                while iter.valid() {
                    observed.push((
                        iter.key().expect("valid entry must have a key").to_vec(),
                        iter.value()
                            .expect("valid entry must have a value")
                            .to_vec(),
                    ));
                    iter.next();
                }
            });
            // Explicit drop on the receiving thread, before it returns, so teardown (iterator,
            // then CF handle, then snapshot, then database) is inside the thread whose lifecycle
            // is under sanitizer observation, not deferred back to the joining thread.
            drop(cursor);
            observed
        });
        let observed = handle.join().expect("cursor thread must not panic");

        let expected: Vec<(Vec<u8>, Vec<u8>)> =
            seed.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
        assert_eq!(
            observed, expected,
            "cursor must read every seeded entry on the receiving thread, in order, after the \
             creating scope exited"
        );
    }
}
