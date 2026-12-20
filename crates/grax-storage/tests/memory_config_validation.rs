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
    }
}

#[test]
fn create_is_refused_before_any_file_exists() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-create-refused").unwrap();
    let path = target.path().to_path_buf();
    let text = reason(create(&path, config(8 * MIB, 4 * MIB), lane(4 * MIB)));
    assert!(text.contains("write lane"), "{text}");
    assert!(!path.exists(), "nothing was created");
    target.cleanup().unwrap();
}

#[test]
fn open_is_refused_with_the_store_intact_and_opens_under_a_valid_lane() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-open-refused").unwrap();
    let path = target.path().to_path_buf();
    let memory = config(8 * MIB, 4 * MIB);
    let db = create(&path, memory, lane(3 * MIB)).unwrap();
    let node = db.create_node(vec![], Default::default()).unwrap();
    drop(db);
    let text = reason(Database::open_with_config(
        &path,
        lane(4 * MIB),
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
        lane(4 * MIB),
        config(8 * MIB, 4 * MIB),
        Box::new(Sink),
    ));
    // The cache and the floor fit (5 MiB of 8); only the lane makes the sum 9 MiB.
    assert_eq!(
        text,
        "store_cache (4194304) + fixed floors (1048576) + write lane (4194304) = 9437184 exceeds total_ceiling (8388608)"
    );
    assert!(!target.path().exists());
    target.cleanup().unwrap();
}

#[test]
fn equality_passes_and_one_byte_over_fails() {
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-equality").unwrap();
    let path = target.path().to_path_buf();
    let exact = 4 * MIB + FLOOR + 3 * MIB;
    drop(create(&path, config(exact, 4 * MIB), lane(3 * MIB)).unwrap());
    target.cleanup().unwrap();
    let mut target = TemporaryDatabaseTarget::reserve("memcfg-one-over").unwrap();
    let text = reason(create(
        target.path(),
        config(exact - 1, 4 * MIB),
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
