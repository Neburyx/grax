//! The engine options every create and open applies, read back from the options file the engine
//! writes into the store: the log is replayed under absolute consistency, atomic flush is on, and the
//! write-ahead log flush trigger is the configured value, refused when out of range before any file is touched.
#![cfg(unix)]

use std::path::Path;

use grax_storage::{
    CommitEffects, Database, EffectsSink, MemoryConfig, RecoveryConfig, StorageError, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;

const MIB: u64 = 1 << 20;

struct Sink;

impl EffectsSink for Sink {
    fn consume(&self, _effects: CommitEffects) {}
}

fn recovery(wal_flush_trigger_bytes: u64) -> RecoveryConfig {
    RecoveryConfig {
        wal_flush_trigger_bytes,
    }
}

fn create(path: &Path, recovery: RecoveryConfig) -> Result<Database, StorageError> {
    Database::create_with_recovery_config(
        path,
        WriteLimits::default(),
        MemoryConfig::default(),
        recovery,
        Box::new(Sink),
    )
}

fn open(path: &Path, recovery: RecoveryConfig) -> Result<Database, StorageError> {
    Database::open_with_recovery_config(
        path,
        WriteLimits::default(),
        MemoryConfig::default(),
        recovery,
        Box::new(Sink),
    )
}

/// The value of `key` in the newest options file of the store, which the engine writes at every
/// open that changes nothing else.
fn recorded(path: &Path, key: &str) -> String {
    let number = |name: &str| -> Option<u64> { name.strip_prefix("OPTIONS-")?.parse().ok() };
    let newest = std::fs::read_dir(path)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            number(&name).map(|number| (number, name))
        })
        .max()
        .expect("an options file")
        .1;
    let text = std::fs::read_to_string(path.join(newest)).unwrap();
    let prefix = format!("{key}=");
    text.lines()
        .find_map(|line| line.trim().strip_prefix(&prefix).map(str::to_owned))
        .unwrap_or_else(|| panic!("{key} is not in the options file"))
}

fn assert_applied(path: &Path, trigger: u64) {
    assert_eq!(recorded(path, "wal_recovery_mode"), "kAbsoluteConsistency");
    assert_eq!(recorded(path, "atomic_flush"), "true");
    assert_eq!(recorded(path, "avoid_flush_during_shutdown"), "true");
    assert_eq!(recorded(path, "max_total_wal_size"), trigger.to_string());
}

fn refusal<T>(result: Result<T, StorageError>) -> String {
    match result {
        Err(StorageError::MemoryConfigInvalid { reason }) => reason,
        Err(other) => panic!("expected a configuration refusal, got {other:?}"),
        Ok(_) => panic!("expected a configuration refusal"),
    }
}

#[test]
fn every_open_applies_atomic_flush_and_the_default_trigger() {
    let mut target = TemporaryDatabaseTarget::reserve("open-options-default").unwrap();
    let path = target.path().to_path_buf();
    let default = RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES;
    assert_eq!(default, 512 * MIB);
    assert_eq!(RecoveryConfig::default().wal_flush_trigger_bytes, default);

    drop(Database::create(&path).unwrap());
    assert_applied(&path, default);
    drop(Database::open(&path).unwrap());
    assert_applied(&path, default);
    drop(
        Database::open_with_config(
            &path,
            WriteLimits::default(),
            MemoryConfig::default(),
            Box::new(Sink),
        )
        .unwrap(),
    );
    assert_applied(&path, default);
    target.cleanup().unwrap();
}

#[test]
fn a_configured_trigger_applies_to_each_open_that_is_given_it() {
    let mut target = TemporaryDatabaseTarget::reserve("open-options-configured").unwrap();
    let path = target.path().to_path_buf();

    drop(create(&path, recovery(64 * MIB)).unwrap());
    assert_applied(&path, 64 * MIB);
    drop(open(&path, recovery(64 * MIB)).unwrap());
    assert_applied(&path, 64 * MIB);
    // The trigger is an open option: the next open applies the value it is given, not the last one.
    drop(open(&path, recovery(128 * MIB)).unwrap());
    assert_applied(&path, 128 * MIB);
    drop(Database::open(&path).unwrap());
    assert_applied(&path, RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES);
    target.cleanup().unwrap();
}

#[test]
fn a_trigger_outside_the_accepted_range_is_refused_before_any_file_is_touched() {
    let mut target = TemporaryDatabaseTarget::reserve("open-options-refused").unwrap();
    let path = target.path().to_path_buf();
    let (min, max) = (
        RecoveryConfig::MIN_WAL_FLUSH_TRIGGER_BYTES,
        RecoveryConfig::MAX_WAL_FLUSH_TRIGGER_BYTES,
    );

    // Zero is refused: the engine reads it as "derive the limit", not as "no trigger".
    for bad in [0, min - 1, max + 1, u64::MAX] {
        let text = refusal(create(&path, recovery(bad)));
        assert!(text.contains("wal_flush_trigger_bytes"), "{text}");
        assert!(!path.exists(), "nothing was created for {bad}");
    }

    drop(create(&path, recovery(min)).unwrap());
    assert_applied(&path, min);
    for bad in [0, min - 1, max + 1] {
        refusal(open(&path, recovery(bad)));
        assert_applied(&path, min);
    }
    drop(open(&path, recovery(max)).unwrap());
    assert_applied(&path, max);
    target.cleanup().unwrap();
}

#[test]
fn a_store_keeps_its_rows_across_opens_with_different_triggers() {
    let mut target = TemporaryDatabaseTarget::reserve("open-options-rows").unwrap();
    let path = target.path().to_path_buf();
    let db = create(&path, recovery(64 * MIB)).unwrap();
    let node = db.create_node(vec![], Default::default()).unwrap();
    drop(db);
    let db = open(&path, recovery(256 * MIB)).unwrap();
    assert!(db.node(node).unwrap().is_some());
    drop(db);
    target.cleanup().unwrap();
}
