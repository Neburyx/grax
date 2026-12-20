//! A database whose write lane, store cache and fixed floors cannot all be reserved from its
//! total ceiling is refused at create and at open, before any file is touched.
#![cfg(unix)]

use grax_storage::{CommitEffects, Database, EffectsSink, MemoryConfig, StorageError, WriteLimits};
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
