//! The store's stall figures on a real engine: level-0 files are left uncompacted and the triggers
//! of two families lowered, so the engine itself delays and then stops writes.
//!
//! This binary holds one test because it changes the engine's process-wide thread pools.
#![forbid(unsafe_code)]

use std::time::{Duration, Instant};

use grax_core::PropMap;
use grax_storage::{Availability, Database, Figure};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// The engine's own triggers, restored before the store closes.
const DEFAULT_TRIGGERS: (u32, u32, u32) = (4, 20, 36);
const WAIT: Duration = Duration::from_secs(60);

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

fn get<T: Copy + std::fmt::Debug>(figure: &Figure<T>) -> T {
    match figure {
        Ok(Availability::Available(value)) => *value,
        other => panic!("expected a figure, got {other:?}"),
    }
}

#[test]
fn a_delayed_and_a_stopped_write_show_in_the_rate_and_the_flag() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("signals-stall").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // Opening the store sets the pool sizes, so they are changed only afterwards.
    let held = CompactionHeld::new();
    // Fewer files than the engine's compaction trigger, so no flush waits for a compaction.
    for _ in 0..3 {
        db.create_node(Vec::new(), PropMap::new()).unwrap();
        db.flush_for_test().unwrap();
    }
    let healthy = db.store_signals();
    assert!(!get(&healthy.write_stopped));
    assert_eq!(get(&healthy.delayed_write_rate), 0);
    // Statistics are off here, as in production.
    assert_eq!(get(&healthy.stall_delays), 0);
    assert_eq!(get(&healthy.stall_stops), 0);

    // Three files against a slowdown trigger of three: writes are delayed, not stopped.
    db.set_level0_triggers_for_test("nodes", 2, 3, 30).unwrap();
    let delayed = db.store_signals();
    assert!(!get(&delayed.write_stopped));
    assert!(get(&delayed.delayed_write_rate) > 0);
    assert!(get(&delayed.pending_compaction_bytes) > 0);
    assert!(get(&delayed.stall_delays) > 0);
    assert_eq!(get(&delayed.stall_stops), 0);

    // The only family held is stopped, so no family is delayed.
    db.set_level0_triggers_for_test("nodes", 2, 3, 3).unwrap();
    let stopped = db.store_signals();
    assert!(get(&stopped.write_stopped));
    assert_eq!(get(&stopped.delayed_write_rate), 0);
    assert!(get(&stopped.stall_stops) > 0);

    // A second family delayed while the first is stopped.
    db.set_level0_triggers_for_test("meta", 2, 3, 30).unwrap();
    let both = db.store_signals();
    assert!(get(&both.write_stopped));
    assert!(get(&both.delayed_write_rate) > 0);

    drop(held);
    let deadline = Instant::now() + WAIT;
    loop {
        let cleared = db.store_signals();
        if !get(&cleared.write_stopped) && get(&cleared.delayed_write_rate) == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "the stall did not clear");
        std::thread::sleep(Duration::from_millis(10));
    }
    let (compaction, slowdown, stop) = DEFAULT_TRIGGERS;
    for family in ["nodes", "meta"] {
        db.set_level0_triggers_for_test(family, compaction, slowdown, stop)
            .unwrap();
    }
}
