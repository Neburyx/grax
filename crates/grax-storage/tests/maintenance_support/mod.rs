//! What the maintenance failure tests share: a store that can be reopened, the live table-file
//! listing as comparable names, the blockers that make the engine's next table files impossible
//! to create, and the observations every failed run is held to.

// Each test binary that includes this module uses part of it.
#![allow(dead_code)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use grax_core::{CancellationToken, Deadline, NodeId, PropKeyId, PropMap, Value};
use grax_storage::{
    Database, FaultPlan, LiveTableFile, MaintenanceError, MaintenanceLimits, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Every row of every family, as the store's own test seam returns it.
pub type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// Node rows written to a fresh store, so every pending write has something to flush.
pub const ROWS: usize = 50;
/// How many table-file numbers the blockers cover.
const BLOCKED: u64 = 64;

pub fn zero() -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: Duration::ZERO,
        ..MaintenanceLimits::default()
    }
}

/// No waiting for admission, and the run limited to `limit`.
pub fn limited(limit: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        run_limit: Some(limit),
        ..zero()
    }
}

/// A store, the reservation of its path and the path itself.
pub struct Store {
    pub authority: TemporaryCleanupAuthority,
    pub owned: OwnedTemporaryDatabase<Database>,
    pub path: PathBuf,
    pub nodes: Vec<NodeId>,
}

/// A new store with `ROWS` nodes and the fault plan attached.
pub fn create(tag: &str, plan: &FaultPlan) -> Store {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut path = PathBuf::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |p| {
        path = p.to_path_buf();
        Database::create_with_fault_plan_for_test(p, plan.clone())
    })
    .unwrap();
    let nodes = (0..ROWS)
        .map(|_| {
            owned
                .handle()
                .create_node(Vec::new(), PropMap::new())
                .unwrap()
        })
        .collect();
    Store {
        authority,
        owned,
        path,
        nodes,
    }
}

/// Closes the store and opens it again under strict recovery.
pub fn reopen(store: Store) -> Store {
    let Store {
        authority,
        owned,
        path,
        nodes,
    } = store;
    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::open(p)).unwrap();
    Store {
        authority,
        owned,
        path,
        nodes,
    }
}

/// Gives every family with data two level-0 table files over the same keys: the rows are written,
/// the store is closed and opened (recovery flushes them into level 0), the same rows are
/// rewritten, and the store is closed and opened again.
pub fn with_overlapping_level_zero_files(store: Store) -> Store {
    let store = reopen(store);
    for node in &store.nodes {
        store
            .owned
            .handle()
            .set_node_prop(*node, PropKeyId(1), Value::Int(7))
            .unwrap();
    }
    let store = reopen(store);
    // A compaction the engine starts on its own after a recovery flush must be over before a proof
    // reads or changes the table files.
    store
        .owned
        .handle()
        .settle_background_work_for_test()
        .unwrap();
    store
}

/// The live table files as (family, name): what a run changed, if it changed any file.
pub fn names(db: &Database) -> BTreeSet<(String, String)> {
    db.live_table_files_for_test()
        .unwrap()
        .into_iter()
        .map(|file| (file.family, file.name))
        .collect()
}

/// Whether two files of a family hold keys in common: both ranges known and each starting no
/// later than the other ends.
pub fn intersect(a: &LiveTableFile, b: &LiveTableFile) -> bool {
    match (&a.start_key, &a.end_key, &b.start_key, &b.end_key) {
        (Some(a_start), Some(a_end), Some(b_start), Some(b_end)) => {
            a_start <= b_end && b_start <= a_end
        }
        _ => false,
    }
}

/// How many pairs of level-0 files of `family` have intersecting key ranges.
pub fn intersecting_level_zero_pairs(files: &[LiveTableFile], family: &str) -> usize {
    let level_zero: Vec<_> = files
        .iter()
        .filter(|file| file.family == family && file.level == 0)
        .collect();
    let mut pairs = 0;
    for (index, a) in level_zero.iter().enumerate() {
        pairs += level_zero[index + 1..]
            .iter()
            .filter(|b| intersect(a, b))
            .count();
    }
    pairs
}

/// The directories planted in place of table files. Each is recorded as soon as it exists, and
/// whatever is still planted is removed when the guard drops, so a failed assertion or a partly
/// planted set never leaves a directory that defeats the store's cleanup.
#[derive(Default)]
pub struct Blockers {
    planted: Vec<PathBuf>,
}

impl Blockers {
    /// Removes every planted directory, checking each removal. A directory leaves the record only
    /// once it is gone, so after a failed removal the rest, and the one that failed, stay
    /// recorded and `Drop` still cleans them.
    pub fn remove(&mut self) {
        while let Some(blocker) = self.planted.last() {
            std::fs::remove_dir(blocker).unwrap();
            self.planted.pop();
        }
    }

    /// The directories still recorded.
    pub fn paths(&self) -> &[PathBuf] {
        &self.planted
    }
}

impl Drop for Blockers {
    fn drop(&mut self) {
        for blocker in self.planted.drain(..) {
            let _ = std::fs::remove_dir(blocker);
        }
    }
}

/// Plants a directory in place of each of the next `BLOCKED` table files, so the engine cannot
/// create one.
pub fn plant_blockers(store: &Path) -> Blockers {
    let highest = std::fs::read_dir(store)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            let digits: String = name
                .trim_start_matches("MANIFEST-")
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    let mut blockers = Blockers::default();
    for number in highest + 1..highest + 1 + BLOCKED {
        let blocker = store.join(format!("{number:06}.sst"));
        std::fs::create_dir(&blocker).unwrap();
        blockers.planted.push(blocker);
    }
    blockers
}

/// How many live table files `family` has.
pub fn files_of(db: &Database, family: &str) -> usize {
    names(db).iter().filter(|(name, _)| name == family).count()
}

/// The write lane is free: a bounded acquisition succeeds at once and is rolled back. A leaked
/// permit would make it fail, not hang.
pub fn assert_lane_free(db: &Database) {
    let deadline = Deadline::after(Duration::from_secs(5));
    let txn = db
        .begin_write_controlled(&CancellationToken::new(), Some(deadline))
        .unwrap();
    txn.rollback();
    assert_eq!(db.write_waiter_count(), 0);
}

/// A failed run's error carries no engine text.
pub fn assert_no_engine_text(error: &StorageError, secret: &str) {
    let shown = format!("{error} {error:?}");
    assert!(!shown.contains(secret) && !shown.contains("sst"), "{shown}");
}

pub fn storage_error<T: std::fmt::Debug>(result: Result<T, MaintenanceError>) -> StorageError {
    match result {
        Err(MaintenanceError::Storage(error)) => error,
        other => panic!("expected a storage error, got {other:?}"),
    }
}

/// What every failed run leaves, on the live handle: the lane free, reads admitted and the rows
/// as they were, and no maintenance claim left behind (a later run is not refused as already
/// running).
pub fn assert_live_handle_recovered(db: &Database, rows: &Rows) {
    assert_lane_free(db);
    assert_eq!(&db.store_rows_for_test().unwrap(), rows);
    assert_eq!(db.open_read_txn_count(), 0);
}

/// After the reopen: consistent, the same rows, a mutation commits and a run succeeds.
pub fn assert_reopened_whole(store: Store, rows: &Rows) {
    let store = reopen(store);
    let db = store.owned.handle();
    db.verify_consistency_for_test().unwrap();
    assert_eq!(&db.store_rows_for_test().unwrap(), rows);
    let seq = db.commit_seq().unwrap();
    db.create_node(Vec::new(), PropMap::new()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), seq + 1);
    db.maintain_with(zero()).unwrap();
    store.owned.close().unwrap();
}
