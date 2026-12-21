//! The pressure classification of a live database: thresholds given at create and at open
//! control it, it follows the governor and clears without a timer, a figure that could not be
//! read is listed and never counted clear, and a stopped write or a governor refusal is not
//! itself pressure. The per-signal comparison rules are tested on plain values beside the code.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;

use commit_matrix::process::{Published, BOUND};
use grax_core::{MemoryOwner, PropKeyId, PropMap, Value};
use grax_storage::{
    CommitEffects, Database, EffectsSink, FaultPlan, FaultStatusKind, MemoryConfig, PressureKind,
    PressureState, PressureThresholds, RecoveryBudget, RecoveryConfig, StorageError, WriteLimits,
};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    TemporaryProcessWaitTimeoutError,
};
use std::collections::BTreeMap;
use std::process::{Command, Stdio};

const MIB: usize = 1 << 20;
/// Exit code of a child that ran its whole scenario.
const DONE: i32 = 42;

struct Sink;
impl EffectsSink for Sink {
    fn consume(&self, _effects: CommitEffects) {}
}

fn lane() -> WriteLimits {
    WriteLimits {
        max_write_bytes: (8 * MIB) as u64,
        ..WriteLimits::default()
    }
}

/// A 16 MiB store budget (a 4 MiB write-buffer limit) in a 64 MiB ceiling.
fn config(thresholds: PressureThresholds) -> MemoryConfig {
    MemoryConfig {
        total_ceiling: 64 * MIB,
        store_cache: 16 * MIB,
        thresholds,
        ..MemoryConfig::default()
    }
}

fn create(path: &std::path::Path, thresholds: PressureThresholds) -> Database {
    Database::create_with_config(path, lane(), config(thresholds), Box::new(Sink)).unwrap()
}

fn open(path: &std::path::Path, thresholds: PressureThresholds) -> Database {
    Database::open_with_config(path, lane(), config(thresholds), Box::new(Sink)).unwrap()
}

fn governed(percent: u8) -> PressureThresholds {
    PressureThresholds {
        governed_percent: percent,
        ..PressureThresholds::default()
    }
}

#[test]
fn a_fresh_store_at_the_defaults_is_normal_and_every_existing_path_still_works() {
    let mut target = TemporaryDatabaseTarget::reserve("pressure-defaults").unwrap();
    let defaults = PressureThresholds::default();
    let db = create(target.path(), defaults);
    let pressure = db.memory_pressure().unwrap();
    assert_eq!(pressure.state, PressureState::Normal);
    assert!(pressure.signals.is_empty(), "{pressure:?}");
    // Gaps the engine does not expose are not failures, so nothing is listed.
    assert!(pressure.unverified.is_empty(), "{pressure:?}");
    drop(db);

    let db = open(target.path(), defaults);
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);
    let (db, _) = Database::open_reported_with_config(
        target.path(),
        lane(),
        config(defaults),
        RecoveryConfig::default(),
        Box::new(Sink),
        RecoveryBudget::default(),
    )
    .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);

    // The shipped defaults, whole, create and reopen.
    let mut target2 = TemporaryDatabaseTarget::reserve("pressure-shipped").unwrap();
    let db = Database::create(target2.path()).unwrap();
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);
    let db = Database::open(target2.path()).unwrap();
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);
    target2.cleanup().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn the_result_is_deterministic_on_a_quiet_store() {
    let mut target = TemporaryDatabaseTarget::reserve("pressure-deterministic").unwrap();
    let db = create(target.path(), governed(1));
    let first = db.memory_pressure().unwrap();
    assert_eq!(first, db.memory_pressure().unwrap());
    assert_eq!(first, db.memory_pressure().unwrap());
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn a_lowered_governed_threshold_given_at_create_controls_the_result_and_a_reopen_uses_its_own() {
    let mut target = TemporaryDatabaseTarget::reserve("pressure-thresholds").unwrap();
    let db = create(target.path(), governed(1));
    let pressure = db.memory_pressure().unwrap();
    assert_eq!(pressure.state, PressureState::Pressure);
    assert_eq!(pressure.signals.len(), 1, "{pressure:?}");
    let signal = pressure.signals[0];
    assert_eq!(signal.kind, PressureKind::GovernedUsage);
    assert_eq!(signal.observed, db.governor().in_use());
    assert_eq!(signal.bound, 64 * MIB);
    assert_eq!(signal.threshold_percent, 1);
    drop(db);

    // The thresholds are not stored: an open that gives the defaults is clear.
    let db = open(target.path(), PressureThresholds::default());
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);

    let db = open(target.path(), governed(1));
    assert_eq!(
        db.memory_pressure().unwrap().signals[0].threshold_percent,
        1
    );
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn governed_pressure_arrives_at_the_threshold_and_clears_when_the_reservation_is_released() {
    let mut target = TemporaryDatabaseTarget::reserve("pressure-governed").unwrap();
    let db = create(target.path(), governed(50));
    let half = 32 * MIB;
    let floor = db.governor().in_use();
    assert!(floor < half, "the fixed floors are under half the ceiling");

    let below = db
        .governor()
        .try_reserve(MemoryOwner::Query, half - floor - 1)
        .unwrap();
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);

    let last_byte = db.governor().try_reserve(MemoryOwner::Query, 1).unwrap();
    let pressure = db.memory_pressure().unwrap();
    assert_eq!(pressure.state, PressureState::Pressure);
    assert_eq!(pressure.signals.len(), 1, "{pressure:?}");
    assert_eq!(pressure.signals[0].kind, PressureKind::GovernedUsage);
    assert_eq!(pressure.signals[0].observed, half);
    assert_eq!(pressure.signals[0].bound, 64 * MIB);

    drop(last_byte);
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(below);
    assert_eq!(db.governor().in_use(), floor);
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn an_unverified_figure_is_listed_and_not_counted_clear() {
    let mut target = TemporaryDatabaseTarget::reserve("pressure-unverified").unwrap();
    let db = create(target.path(), PressureThresholds::default());

    let wrong = db
        .memory_pressure_overriding_for_test("nodes", "rocksdb.block-cache-capacity", Ok(1234))
        .unwrap();
    assert_eq!(wrong.state, PressureState::Normal);
    assert_eq!(wrong.unverified.len(), 1, "{wrong:?}");
    assert_eq!(wrong.unverified[0].figure, "cache_capacity");
    assert!(wrong.unverified[0].reason.contains("1234"), "{wrong:?}");

    let readers = db
        .memory_pressure_overriding_for_test(
            "edges",
            "rocksdb.estimate-table-readers-mem",
            Err("injected".to_owned()),
        )
        .unwrap();
    assert_eq!(readers.state, PressureState::Normal);
    assert_eq!(readers.unverified.len(), 1, "{readers:?}");
    assert_eq!(readers.unverified[0].figure, "table_readers");
    assert!(readers.unverified[0].reason.contains("injected"));

    let memtable = db
        .memory_pressure_overriding_for_test(
            "meta",
            "rocksdb.cur-size-all-mem-tables",
            Err("injected".to_owned()),
        )
        .unwrap();
    assert_eq!(memtable.unverified.len(), 1, "{memtable:?}");
    assert_eq!(memtable.unverified[0].figure, "memtable_unflushed");

    // A failed figure does not hide a signal the read figures raise.
    drop(db);
    let db = open(target.path(), governed(1));
    let both = db
        .memory_pressure_overriding_for_test(
            "edges",
            "rocksdb.estimate-table-readers-mem",
            Err("injected".to_owned()),
        )
        .unwrap();
    assert_eq!(both.state, PressureState::Pressure);
    assert_eq!(both.unverified.len(), 1);
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn a_stopped_write_is_not_memory_pressure() {
    let plan = FaultPlan::new();
    let mut target = TemporaryDatabaseTarget::reserve("pressure-write-stopped").unwrap();
    let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
    plan.arm_next_commit_failure_with_status(
        FaultStatusKind::Incomplete,
        "Result incomplete: IO error: No space left on device: detail".to_owned(),
    );
    let error = db
        .create_node(vec![], PropMap::new())
        .expect_err("the armed status fails the commit");
    assert!(matches!(error, StorageError::WriteStopped), "{error:?}");
    let pressure = db.memory_pressure().unwrap();
    assert_eq!(pressure.state, PressureState::Normal);
    assert!(pressure.signals.is_empty(), "{pressure:?}");
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn a_governor_refusal_stays_a_resource_error_and_is_separate_from_the_state() {
    let mut target = TemporaryDatabaseTarget::reserve("pressure-refusal").unwrap();
    let db = create(target.path(), PressureThresholds::default());
    let headroom = db.governor().cap() - db.governor().in_use();
    let held = db
        .governor()
        .try_reserve(MemoryOwner::Query, headroom)
        .unwrap();
    let error = db
        .create_node(vec![], PropMap::new())
        .expect_err("no headroom is left for the write");
    assert!(matches!(error, StorageError::Resource(_)), "{error:?}");
    // The only signal is the one the held reservation itself raises.
    let pressure = db.memory_pressure().unwrap();
    assert_eq!(pressure.state, PressureState::Pressure);
    let kinds: Vec<_> = pressure.signals.iter().map(|s| s.kind).collect();
    assert_eq!(kinds, [PressureKind::GovernedUsage], "{pressure:?}");
    drop(held);
    assert_eq!(db.memory_pressure().unwrap().state, PressureState::Normal);
    drop(db);
    target.cleanup().unwrap();
}

/// Puts `bytes` of payload into the nodes family in one transaction and commits it.
fn commit_payload(db: &Database, bytes: usize) {
    const PIECE: usize = 256 * 1024;
    let txn = db.begin_write().expect("begin");
    for _ in 0..bytes.div_ceil(PIECE) {
        let props = BTreeMap::from([(PropKeyId(1), Value::Bytes(vec![7u8; PIECE]))]);
        txn.create_node(vec![], props).expect("create node");
    }
    txn.commit().expect("commit");
}

/// Runs in the child: commits transactions that each hold more than the write-buffer limit in one
/// family, and checks that the manager's overshoot is signalled.
#[test]
fn pressure_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    if scenario != "pressure-overshoot" {
        return;
    }
    let path = std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB");
    let db = create(std::path::Path::new(&path), PressureThresholds::default());
    let limit = db
        .engine_memory()
        .expect("figures")
        .write_buffers
        .configured_limit;
    let mut signalled = false;
    for _ in 0..3 {
        commit_payload(&db, limit + 2 * MIB);
        let pressure = db.memory_pressure().expect("pressure");
        if let Some(signal) = pressure
            .signals
            .iter()
            .find(|s| s.kind == PressureKind::WriteBufferUsage)
        {
            assert!(signal.observed > signal.bound, "{signal:?}");
            assert_eq!(signal.bound, limit);
            assert_eq!(signal.threshold_percent, 100);
            assert_eq!(pressure.state, PressureState::Pressure);
            signalled = true;
        }
    }
    assert!(signalled, "no commit left the manager above its limit");
    std::process::exit(DONE);
}

const LOG: &str = "pressure-overshoot-child.log";

#[test]
fn a_write_buffer_overshoot_is_signalled() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("pressure-overshoot").unwrap(),
    );
    // The child's output goes to a file beside the database, so a failure can say why. The guard
    // removes the file however this test ends, so the sandbox can be removed.
    let path = authority.path().unwrap();
    let _published = Published::new(&path, &[LOG]);
    let log = path.parent().unwrap().join(LOG);
    let file = std::fs::File::create(&log).unwrap();
    let errors = file.try_clone().unwrap();
    let exe = std::env::current_exe().unwrap();
    let running = RunningTemporaryProcess::spawn(&authority, |path| {
        Command::new(&exe)
            .args([
                "--exact",
                "pressure_child_entrypoint",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("GRAX_CRASH_SCENARIO", "pressure-overshoot")
            .env("GRAX_CRASH_DB", path)
            .stdout(Stdio::from(file))
            .stderr(Stdio::from(errors))
            .spawn()
    })
    .expect("spawn child");
    let output = || std::fs::read_to_string(&log).unwrap_or_default();
    match running.wait_timeout(BOUND) {
        Ok(terminated) => assert_eq!(
            terminated.status().code(),
            Some(DONE),
            "{:?}\nchild output:\n{}",
            terminated.status(),
            output()
        ),
        Err(TemporaryProcessWaitTimeoutError::TimedOut(still_running)) => {
            let _terminated = still_running
                .kill_and_wait()
                .expect("the child must be terminated");
            panic!(
                "the child did not end within {BOUND:?}\nchild output:\n{}",
                output()
            );
        }
        Err(other) => panic!("waiting for the child failed: {other:?}"),
    }
}
