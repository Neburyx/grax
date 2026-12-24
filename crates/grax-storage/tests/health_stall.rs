//! The store's stall signal on a real engine: level-0 files are left uncompacted and the triggers
//! of one family lowered, so the engine itself delays and then stops writes.
//!
//! This binary holds one test because it changes the engine's process-wide thread pools.

use std::time::{Duration, Instant};

use grax_core::PropMap;
use grax_storage::{Database, StallSignal, StorageHealthState, StoreReadCheck, StoreWriteCheck};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// The engine's own triggers, restored before the store closes.
const DEFAULT_TRIGGERS: (u32, u32, u32) = (4, 20, 36);
const WAIT: Duration = Duration::from_secs(30);

/// No compaction runs while this lives: the pools that run one have no threads. Flush threads stay.
struct CompactionHeld(rocksdb::Env);

impl CompactionHeld {
    fn new() -> Self {
        let mut env = rocksdb::Env::new().unwrap();
        env.set_low_priority_background_threads(0);
        env.set_bottom_priority_background_threads(0);
        Self(env)
    }
}

impl Drop for CompactionHeld {
    fn drop(&mut self) {
        self.0.set_low_priority_background_threads(1);
    }
}

fn wait_for(db: &Database, signal: StallSignal) {
    let deadline = Instant::now() + WAIT;
    while db.storage_health().stall != signal {
        assert!(Instant::now() < deadline, "no {signal:?} within {WAIT:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_real_delayed_and_stopped_write_is_reported_until_compaction_clears_it() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("health-stall").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // Opening the store sets the pool sizes, so they are changed only afterwards.
    let held = CompactionHeld::new();
    // Fewer files than the engine's compaction trigger, so no flush waits for a compaction.
    for _ in 0..3 {
        db.create_node(Vec::new(), PropMap::new()).unwrap();
        db.flush_for_test().unwrap();
    }
    let healthy = db.storage_health();
    assert_eq!(healthy.stall, StallSignal::Clear);
    assert_eq!(healthy.state, StorageHealthState::Healthy);

    // Three files against a slowdown trigger of three: writes are delayed, not stopped.
    db.set_level0_triggers_for_test("nodes", 2, 3, 30).unwrap();
    let delayed = db.storage_health();
    assert_eq!(delayed.stall, StallSignal::Stalled);
    assert_eq!(delayed.state, StorageHealthState::Stalled);
    assert!(db.write_refusal().is_none(), "a stall is no refusal");

    // The same files against a stop trigger of three: writes are stopped. Nothing is written now.
    db.set_level0_triggers_for_test("nodes", 2, 3, 3).unwrap();
    let stopped = db.storage_health();
    assert_eq!(stopped.stall, StallSignal::Stalled);
    assert_eq!(stopped.state, StorageHealthState::Stalled);
    assert!(stopped.cause.is_none());
    // The write check does not wait for the stall, and reads go on.
    let check = db.can_accept_write();
    assert!(matches!(check, StoreWriteCheck::Stalled), "{check:?}");
    assert!(matches!(db.can_read(), StoreReadCheck::Passed));

    drop(held);
    wait_for(db, StallSignal::Clear);
    assert_eq!(db.storage_health().state, StorageHealthState::Healthy);
    let check = db.can_accept_write();
    assert!(matches!(check, StoreWriteCheck::Passed), "{check:?}");
    let (compaction, slowdown, stop) = DEFAULT_TRIGGERS;
    db.set_level0_triggers_for_test("nodes", compaction, slowdown, stop)
        .unwrap();
}
