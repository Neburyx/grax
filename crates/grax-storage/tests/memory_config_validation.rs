//! A database whose write lane, store cache and fixed floors cannot all be reserved from its
//! total ceiling is refused at create and at open, before any file is touched.
#![cfg(unix)]

use grax_storage::{
    CommitEffects, Database, EffectsSink, MemoryConfig, OpenPhase, PressureThresholds,
    RecoveryBudget, RecoveryConfig, StorageError, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;

const MIB: usize = 1 << 20;
/// The dictionary read cache's fixed reservation, the one floor besides the store cache.
const FLOOR: usize = MIB;

struct Sink;

impl EffectsSink for Sink {
    fn consume(&self, _effects: CommitEffects) {}
}

fn lane(bytes: usize) -> WriteLimits {
    WriteLimits {
        max_write_bytes: bytes as u64,
        ..WriteLimits::default()
    }
}

fn create(
    path: &std::path::Path,
    memory: MemoryConfig,
    limits: WriteLimits,
) -> Result<Database, StorageError> {
    Database::create_with_config(path, limits, memory, Box::new(Sink))
}

/// The refusal text of a create or open that must be a memory configuration refusal.
fn reason(result: Result<Database, StorageError>) -> String {
    match result {
        Err(StorageError::MemoryConfigInvalid { reason }) => reason,
        Err(other) => panic!("expected a memory configuration refusal, got {other:?}"),
        Ok(_) => panic!("expected a memory configuration refusal, the database was created"),
    }
}

fn config(total_ceiling: usize, store_cache: usize) -> MemoryConfig {
    MemoryConfig {
        total_ceiling,
        store_cache,
        write_buffer_percent: MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
        thresholds: PressureThresholds::default(),
    }
}

/// The smallest store budget the default split accepts: a quarter of it is the 4 MiB minimum.
const MIN_BUDGET: usize = 16 * MIB;

#[test]
fn create_is_refused_before_any_file_exists() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-create-refused").unwrap();
    let path = target.path().to_path_buf();
    let text = reason(create(&path, config(24 * MIB, MIN_BUDGET), lane(8 * MIB)));
    assert!(text.contains("write lane"), "{text}");
    assert!(!path.exists(), "nothing was created");
    target.cleanup().unwrap();
}

#[test]
fn open_is_refused_with_the_store_intact_and_opens_under_a_valid_lane() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-open-refused").unwrap();
    let path = target.path().to_path_buf();
    let memory = config(24 * MIB, MIN_BUDGET);
    let db = create(&path, memory, lane(3 * MIB)).unwrap();
    let node = db.create_node(vec![], Default::default()).unwrap();
    drop(db);
    let text = reason(Database::open_with_config(
        &path,
        lane(8 * MIB),
        memory,
        Box::new(Sink),
    ));
    assert!(text.contains("write lane"), "{text}");
    let db = Database::open_with_config(&path, lane(3 * MIB), memory, Box::new(Sink)).unwrap();
    assert!(
        db.node(node).unwrap().is_some(),
        "the store was left intact"
    );
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn open_of_a_missing_store_reports_the_configuration_refusal_first() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-open-missing").unwrap();
    let text = reason(Database::open_with_config(
        target.path(),
        lane(8 * MIB),
        config(24 * MIB, MIN_BUDGET),
        Box::new(Sink),
    ));
    // The cache and the floor fit (17 MiB of 24); only the lane makes the sum 25 MiB.
    assert_eq!(
        text,
        "store_cache (16777216) + fixed floors (1048576) + write lane (8388608) = 26214400 exceeds total_ceiling (25165824)"
    );
    assert!(!target.path().exists());
    target.cleanup().unwrap();
}

#[test]
fn equality_passes_and_one_byte_over_fails() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-equality").unwrap();
    let path = target.path().to_path_buf();
    let exact = MIN_BUDGET + FLOOR + 3 * MIB;
    drop(create(&path, config(exact, MIN_BUDGET), lane(3 * MIB)).unwrap());
    target.cleanup().unwrap();
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-one-over").unwrap();
    let text = reason(create(
        target.path(),
        config(exact - 1, MIN_BUDGET),
        lane(3 * MIB),
    ));
    assert!(text.contains("exceeds total_ceiling"), "{text}");
    target.cleanup().unwrap();
}

#[test]
fn floor_addition_overflow_is_refused() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-floor-overflow").unwrap();
    let text = reason(create(
        target.path(),
        config(usize::MAX, usize::MAX),
        lane(0),
    ));
    assert!(text.contains("overflows"), "{text}");
    assert!(!target.path().exists());
    target.cleanup().unwrap();
}

#[test]
fn lane_addition_overflow_is_refused() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-lane-overflow").unwrap();
    let memory = config(usize::MAX, usize::MAX - FLOOR);
    let text = reason(create(target.path(), memory, lane(1)));
    assert!(
        text.contains("write lane") && text.contains("overflows"),
        "{text}"
    );
    assert!(!target.path().exists());
    target.cleanup().unwrap();
}

#[test]
fn a_store_cache_over_the_ceiling_keeps_its_message() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-message").unwrap();
    let text = reason(create(target.path(), config(MIB, 2 * MIB), lane(0)));
    assert_eq!(
        text,
        "store_cache (2097152) + fixed floors (1048576) = 3145728 exceeds total_ceiling (1048576)"
    );
    target.cleanup().unwrap();
}

#[test]
fn shipped_defaults_are_accepted() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-defaults").unwrap();
    let db = create(
        target.path(),
        MemoryConfig::default(),
        WriteLimits::default(),
    )
    .unwrap();
    // 256 MiB cache + 1 MiB floor + 256 MiB lane = 513 MiB, within the 1 GiB ceiling.
    assert_eq!(db.write_lane_bytes(), 256 * MIB);
    assert_eq!(db.pressure_thresholds(), PressureThresholds::default());
    assert_eq!(
        db.pressure_thresholds(),
        PressureThresholds {
            governed_percent: 80,
            write_buffer_percent_of_limit: 100,
            cache_percent_of_capacity: 100,
            pinned_percent_of_capacity: 50,
        }
    );
    drop(db);
    target.cleanup().unwrap();
}

fn percent(write_buffer_percent: u8) -> MemoryConfig {
    MemoryConfig {
        write_buffer_percent,
        ..config(64 * MIB, MIN_BUDGET)
    }
}

#[test]
fn a_write_buffer_percent_outside_one_to_ninety_nine_is_refused_before_any_file_exists() {
    for value in [0u8, 100, 255] {
        let mut target = TemporaryDatabaseTarget::reserve("memcfg-percent").unwrap();
        let text = reason(create(target.path(), percent(value), lane(0)));
        assert!(text.contains("write_buffer_percent"), "{value}: {text}");
        assert!(!target.path().exists(), "{value}: nothing was created");
        target.cleanup().unwrap();
    }
}

#[test]
fn a_write_buffer_limit_under_four_mib_is_refused_and_exactly_four_is_accepted() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-limit-minimum").unwrap();
    let text = reason(create(
        target.path(),
        config(64 * MIB, MIN_BUDGET - 1),
        lane(0),
    ));
    assert!(text.contains("below the minimum"), "{text}");
    assert!(!target.path().exists());
    drop(create(target.path(), config(64 * MIB, MIN_BUDGET), lane(0)).unwrap());
    target.cleanup().unwrap();

    // One percent of 400 MiB is exactly the 4 MiB minimum.
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-limit-one-percent").unwrap();
    let memory = MemoryConfig {
        write_buffer_percent: 1,
        ..config(512 * MIB, 400 * MIB)
    };
    drop(create(target.path(), memory, lane(0)).unwrap());
    target.cleanup().unwrap();
}

#[test]
fn a_store_budget_the_limit_cannot_be_derived_from_is_refused_before_any_file_exists() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-budget-too-large").unwrap();
    let memory = config(usize::MAX, usize::MAX / 8 + 1);
    let text = reason(create(target.path(), memory, lane(0)));
    assert!(text.contains("largest budget"), "{text}");
    assert!(!target.path().exists());
    target.cleanup().unwrap();
}

#[test]
fn the_new_refusals_apply_to_an_open_before_the_store_is_looked_at() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-open-split").unwrap();
    for (memory, needle) in [
        (percent(0), "write_buffer_percent"),
        (config(64 * MIB, MIN_BUDGET - 1), "below the minimum"),
        (config(usize::MAX, usize::MAX / 8 + 1), "largest budget"),
    ] {
        let text = reason(Database::open_with_config(
            target.path(),
            lane(0),
            memory,
            Box::new(Sink),
        ));
        assert!(text.contains(needle), "{needle}: {text}");
    }
    assert!(!target.path().exists());
    target.cleanup().unwrap();
}

#[test]
fn a_lane_that_does_not_fit_is_reported_before_an_invalid_split() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-precedence").unwrap();
    // A 5 MiB budget has a 1.25 MiB write-buffer limit, below the minimum, and the 8 MiB lane
    // overflows the 8 MiB ceiling: the earlier, unchanged refusal is the one reported.
    let text = reason(create(
        target.path(),
        config(8 * MIB, 5 * MIB),
        lane(8 * MIB),
    ));
    assert_eq!(
        text,
        "store_cache (5242880) + fixed floors (1048576) + write lane (8388608) = 14680064 exceeds total_ceiling (8388608)"
    );
    target.cleanup().unwrap();
}

type Set = fn(&mut PressureThresholds, u8);

/// Each threshold field with the setter that changes only it.
const FIELDS: [(&str, Set); 4] = [
    ("governed_percent", |t, v| t.governed_percent = v),
    ("write_buffer_percent_of_limit", |t, v| {
        t.write_buffer_percent_of_limit = v
    }),
    ("cache_percent_of_capacity", |t, v| {
        t.cache_percent_of_capacity = v
    }),
    ("pinned_percent_of_capacity", |t, v| {
        t.pinned_percent_of_capacity = v
    }),
];

fn with_threshold(set: Set, value: u8) -> MemoryConfig {
    let mut memory = config(64 * MIB, MIN_BUDGET);
    set(&mut memory.thresholds, value);
    memory
}

#[test]
fn each_threshold_accepts_one_and_one_hundred() {
    for (name, set) in FIELDS {
        for value in [1u8, 100] {
            let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-ok").unwrap();
            let db = create(target.path(), with_threshold(set, value), lane(0))
                .unwrap_or_else(|e| panic!("{name}={value}: {e}"));
            drop(db);
            target.cleanup().unwrap();
        }
    }
}

#[test]
fn each_threshold_outside_one_to_one_hundred_is_refused_before_any_file_exists() {
    for (name, set) in FIELDS {
        for value in [0u8, 101, 255] {
            let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-bad").unwrap();
            let text = reason(create(target.path(), with_threshold(set, value), lane(0)));
            assert!(text.contains(name), "{name}={value}: {text}");
            assert!(
                !target.path().exists(),
                "{name}={value}: nothing was created"
            );
            target.cleanup().unwrap();
        }
    }
}

#[test]
fn an_invalid_threshold_refuses_an_open_and_the_store_is_intact() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-open").unwrap();
    let valid = config(64 * MIB, MIN_BUDGET);
    let db = create(target.path(), valid, lane(3 * MIB)).unwrap();
    let node = db.create_node(vec![], Default::default()).unwrap();
    drop(db);
    for (name, set) in FIELDS {
        for value in [0u8, 101] {
            let text = reason(Database::open_with_config(
                target.path(),
                lane(3 * MIB),
                with_threshold(set, value),
                Box::new(Sink),
            ));
            assert!(text.contains(name), "{name}={value}: {text}");
        }
    }
    let db =
        Database::open_with_config(target.path(), lane(3 * MIB), valid, Box::new(Sink)).unwrap();
    assert!(
        db.node(node).unwrap().is_some(),
        "the store was left intact"
    );
    drop(db);
    target.cleanup().unwrap();
}

fn reported(
    path: &std::path::Path,
    memory: MemoryConfig,
) -> Result<(Database, grax_storage::OpenReport), grax_storage::OpenReportError> {
    Database::open_reported_with_config(
        path,
        lane(0),
        memory,
        RecoveryConfig::default(),
        Box::new(Sink),
        RecoveryBudget::default(),
    )
}

#[test]
fn each_threshold_accepts_one_and_one_hundred_on_reopen() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-reopen-ok").unwrap();
    drop(create(target.path(), config(64 * MIB, MIN_BUDGET), lane(0)).unwrap());
    for (name, set) in FIELDS {
        for value in [1u8, 100] {
            let memory = with_threshold(set, value);
            let db = Database::open_with_config(target.path(), lane(0), memory, Box::new(Sink))
                .unwrap_or_else(|e| panic!("{name}={value}: {e}"));
            assert_eq!(
                db.pressure_thresholds(),
                memory.thresholds,
                "{name}={value}"
            );
            drop(db);
            let (db, _) = reported(target.path(), memory)
                .unwrap_or_else(|e| panic!("{name}={value} reported: {e}"));
            assert_eq!(
                db.pressure_thresholds(),
                memory.thresholds,
                "{name}={value}"
            );
            drop(db);
        }
    }
    target.cleanup().unwrap();
}

#[test]
fn an_invalid_threshold_is_refused_before_a_missing_target_is_resolved() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-missing").unwrap();
    for (name, set) in FIELDS {
        for value in [0u8, 101] {
            let text = reason(Database::open_with_config(
                target.path(),
                lane(0),
                with_threshold(set, value),
                Box::new(Sink),
            ));
            assert!(text.contains(name), "{name}={value}: {text}");
        }
    }
    assert!(!target.path().exists(), "nothing was created");
    target.cleanup().unwrap();
}

#[test]
fn an_invalid_threshold_refuses_a_reported_open_before_the_engine() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-reported").unwrap();
    // First a missing target, then an existing store.
    for existing in [false, true] {
        if existing {
            drop(create(target.path(), config(64 * MIB, MIN_BUDGET), lane(0)).unwrap());
        }
        for (name, set) in FIELDS {
            for value in [0u8, 101] {
                let refused = reported(target.path(), with_threshold(set, value))
                    .err()
                    .expect("the open succeeded");
                match &refused.error {
                    StorageError::MemoryConfigInvalid { reason } => {
                        assert!(reason.contains(name), "{name}={value}: {reason}")
                    }
                    other => {
                        panic!("{name}={value}: expected a configuration refusal, got {other:?}")
                    }
                }
                assert_eq!(
                    (refused.phase, refused.elapsed),
                    (OpenPhase::BeforeEngine, None),
                    "{name}={value}"
                );
            }
        }
    }
    target.cleanup().unwrap();
}

fn distinct() -> PressureThresholds {
    PressureThresholds {
        governed_percent: 7,
        write_buffer_percent_of_limit: 33,
        cache_percent_of_capacity: 64,
        pinned_percent_of_capacity: 99,
    }
}

#[test]
fn thresholds_given_at_create_are_readable() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-create").unwrap();
    let memory = MemoryConfig {
        thresholds: distinct(),
        ..config(64 * MIB, MIN_BUDGET)
    };
    let db = create(target.path(), memory, lane(0)).unwrap();
    assert_eq!(db.pressure_thresholds(), distinct());
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn thresholds_given_at_open_are_readable_and_are_not_stored_in_the_database() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-threshold-reopen").unwrap();
    let base = config(64 * MIB, MIN_BUDGET);
    drop(
        create(
            target.path(),
            MemoryConfig {
                thresholds: distinct(),
                ..base
            },
            lane(0),
        )
        .unwrap(),
    );

    // An open without thresholds of its own gets the defaults, not the ones used at create.
    let db = Database::open_with_config(target.path(), lane(0), base, Box::new(Sink)).unwrap();
    assert_eq!(db.pressure_thresholds(), PressureThresholds::default());
    drop(db);

    let db = Database::open_with_config(
        target.path(),
        lane(0),
        MemoryConfig {
            thresholds: distinct(),
            ..base
        },
        Box::new(Sink),
    )
    .unwrap();
    assert_eq!(db.pressure_thresholds(), distinct());
    drop(db);

    let (db, _report) = Database::open_reported_with_config(
        target.path(),
        lane(0),
        MemoryConfig {
            thresholds: distinct(),
            ..base
        },
        RecoveryConfig::default(),
        Box::new(Sink),
        RecoveryBudget::default(),
    )
    .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(db.pressure_thresholds(), distinct());
    drop(db);
    target.cleanup().unwrap();
}
