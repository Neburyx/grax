//! The engine's own figures in the memory observation: the settings the engine was opened with,
//! the figures read from it, the gaps it does not expose, and the independence of two databases.
#![forbid(unsafe_code)]

mod commit_matrix;

use grax_core::{PropKeyId, Value};
use grax_storage::{
    Availability, CommitEffects, Database, EffectsSink, EngineMemory, Figure, MemoryConfig,
    StorageError, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;
use std::collections::BTreeMap;
use std::path::Path;

struct Discard;
impl EffectsSink for Discard {
    fn consume(&self, _effects: CommitEffects) {}
}

const MIB: usize = 1 << 20;

fn config(store_cache: usize) -> MemoryConfig {
    MemoryConfig {
        total_ceiling: 1 << 30,
        store_cache,
        ..MemoryConfig::default()
    }
}

fn create(path: &Path, store_cache: usize) -> Database {
    Database::create_with_config(
        path,
        WriteLimits::default(),
        config(store_cache),
        Box::new(Discard),
    )
    .unwrap()
}

fn available<T: std::fmt::Debug>(figure: &Figure<T>) -> &T {
    match figure {
        Ok(Availability::Available(value)) => value,
        other => panic!("expected a figure, got {other:?}"),
    }
}

fn payload(db: &Database, bytes: usize) {
    let txn = db.begin_write().unwrap();
    for _ in 0..bytes.div_ceil(256 * 1024) {
        let props = BTreeMap::from([(PropKeyId(1), Value::Bytes(vec![9u8; 256 * 1024]))]);
        txn.create_node(vec![], props).unwrap();
    }
    txn.commit().unwrap();
}

/// The newest options file the engine wrote into the store.
fn newest_options(store: &Path) -> String {
    let mut names: Vec<_> = std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("OPTIONS-"))
        .collect();
    names.sort();
    std::fs::read_to_string(store.join(names.last().expect("an options file"))).unwrap()
}

/// The `key=value` lines of the section whose header is exactly `header`.
fn section<'a>(options: &'a str, header: &str) -> Vec<&'a str> {
    options
        .lines()
        .skip_while(|line| *line != header)
        .skip(1)
        .take_while(|line| !line.starts_with('['))
        .map(str::trim)
        .collect()
}

fn assert_settings(options: &str, family_buffer: usize) {
    let database = section(options, "[DBOptions]");
    assert!(database.contains(&"atomic_flush=true"), "{database:?}");
    let trigger = format!(
        "max_total_wal_size={}",
        grax_storage::RecoveryConfig::default().wal_flush_trigger_bytes
    );
    assert!(database.contains(&trigger.as_str()), "{database:?}");
    for name in std::iter::once("default").chain(commit_matrix::FAMILIES) {
        let family = section(options, &format!("[CFOptions \"{name}\"]"));
        for want in [
            format!("write_buffer_size={family_buffer}"),
            "max_write_buffer_number=2".to_owned(),
            format!("max_write_buffer_size_to_maintain={family_buffer}"),
        ] {
            assert!(
                family.contains(&want.as_str()),
                "{name}: {want} in {family:?}"
            );
        }
        let table = section(
            options,
            &format!("[TableOptions/BlockBasedTable \"{name}\"]"),
        );
        for want in [
            "cache_index_and_filter_blocks=true",
            "cache_index_and_filter_blocks_with_high_priority=true",
            "pin_l0_filter_and_index_blocks_in_cache=true",
            "no_block_cache=false",
        ] {
            assert!(table.contains(&want), "{name}: {want} in {table:?}");
        }
    }
}

#[test]
fn the_serializable_settings_reach_the_engine_and_follow_a_changed_budget() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-figures-options").unwrap();
    let db = create(target.path(), 32 * MIB);
    db.close().unwrap();
    // A 32 MiB budget: an 8 MiB write-buffer limit, so 256 KiB per family.
    assert_settings(&newest_options(target.path()), 256 * 1024);

    let db = Database::open_with_config(
        target.path(),
        WriteLimits::default(),
        config(64 * MIB),
        Box::new(Discard),
    )
    .unwrap();
    db.close().unwrap();
    // The settings are open options: the reopen under a larger budget applies its own.
    assert_settings(&newest_options(target.path()), 512 * 1024);
    target.cleanup().unwrap();
}

#[test]
fn every_family_reports_the_configured_capacity_and_the_gaps_are_typed() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-figures-capacity").unwrap();
    let db = create(target.path(), 32 * MIB);
    let memory = db.engine_memory().unwrap();
    assert_eq!(*available(&memory.cache_capacity), 32 * MIB);
    for gap in [
        &memory.block_only_usage,
        &memory.compaction_memory,
        &memory.iterator_memory,
    ] {
        assert!(matches!(gap, Ok(Availability::NotExposed(reason)) if !reason.is_empty()));
    }
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_family_with_another_capacity_or_an_unreadable_figure_fails_only_that_figure() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-figures-failure").unwrap();
    let db = create(target.path(), 32 * MIB);

    let wrong = db
        .engine_memory_overriding_for_test("nodes", "rocksdb.block-cache-capacity", Ok(1234))
        .unwrap();
    match &wrong.cache_capacity {
        Err(StorageError::Io(text)) => {
            assert!(text.contains("nodes") && text.contains("1234"), "{text}");
        }
        other => panic!("expected a typed failure, got {other:?}"),
    }
    assert!(wrong.memtable_active.is_ok() && wrong.table_readers.is_ok());
    assert_eq!(wrong.shared_cache.configured_capacity, 32 * MIB);

    let unreadable = db
        .engine_memory_overriding_for_test(
            "edges",
            "rocksdb.estimate-table-readers-mem",
            Err("injected".to_owned()),
        )
        .unwrap();
    assert!(matches!(&unreadable.table_readers, Err(StorageError::Io(text)) if text == "injected"));
    assert!(unreadable.cache_capacity.is_ok() && unreadable.memtable_active.is_ok());

    // One memtable measurement failing leaves the other two.
    let one = db
        .engine_memory_overriding_for_test(
            "meta",
            "rocksdb.cur-size-all-mem-tables",
            Err("injected".to_owned()),
        )
        .unwrap();
    assert!(one.memtable_unflushed.is_err());
    assert!(one.memtable_active.is_ok() && one.memtable_retained.is_ok());
    db.close().unwrap();
    target.cleanup().unwrap();
}

/// In a quiet store the three memtable sizes nest.
fn assert_nested(memory: &EngineMemory) {
    let (active, unflushed, retained) = (
        *available(&memory.memtable_active),
        *available(&memory.memtable_unflushed),
        *available(&memory.memtable_retained),
    );
    assert!(
        active <= unflushed && unflushed <= retained,
        "{active} {unflushed} {retained}"
    );
}

/// Runs in the child of the workload test: the oversized commits could stall the process, so
/// they never run in the test process itself.
#[cfg(unix)]
#[test]
fn engine_figures_child_entrypoint() {
    if std::env::var("GRAX_CRASH_SCENARIO").as_deref() != Ok("figures-workload") {
        return;
    }
    let path = std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB");
    let db = Database::create_recording_statistics_for_test(
        &path,
        WriteLimits::default(),
        config(16 * MIB),
        Box::new(Discard),
    )
    .unwrap();
    db.settle_background_work_for_test().unwrap();
    let empty = db.memory_accounting().unwrap().engine;
    assert_nested(&empty);
    assert_eq!(db.manager_flush_requests_for_test(), 0);

    // More than the 4 MiB limit in one family, twice: the manager asks the engine to flush.
    payload(&db, 6 * MIB);
    payload(&db, 6 * MIB);
    db.settle_background_work_for_test().unwrap();
    assert!(
        db.manager_flush_requests_for_test() > 0,
        "no flush was requested"
    );
    let flushed = db.memory_accounting().unwrap().engine;
    assert_nested(&flushed);
    assert!(
        *available(&flushed.table_readers) > 0,
        "the flush left a table file with a reader"
    );
    assert!(
        *available(&flushed.memtable_retained) > *available(&empty.memtable_retained),
        "the memtables hold more than when the store was empty"
    );
    assert!(flushed.write_buffers.usage > empty.write_buffers.usage);
    // The store still accepts a write after the flushes settled.
    payload(&db, 1);
    db.commit_seq().unwrap();
    std::process::exit(42);
}

#[cfg(unix)]
#[test]
fn the_figures_follow_a_workload_that_makes_the_manager_ask_for_a_flush() {
    use commit_matrix::process::{spawn_child, terminate_within, BOUND};
    use grax_testkit::TemporaryCleanupAuthority;
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("engine-figures-data").unwrap(),
    );
    let running = spawn_child(
        &authority,
        "engine_figures_child_entrypoint",
        "figures-workload",
    );
    let terminated = terminate_within(running, BOUND);
    assert_eq!(
        terminated.status().code(),
        Some(42),
        "{:?}",
        terminated.status()
    );
}

#[test]
fn databases_keep_independent_caches_even_at_equal_budgets() {
    let mut first_target = TemporaryDatabaseTarget::reserve("engine-figures-first").unwrap();
    let mut second_target = TemporaryDatabaseTarget::reserve("engine-figures-second").unwrap();
    let mut third_target = TemporaryDatabaseTarget::reserve("engine-figures-third").unwrap();
    let first = create(first_target.path(), 32 * MIB);
    let second = create(second_target.path(), 64 * MIB);
    let equal = create(third_target.path(), 32 * MIB);
    for (db, capacity) in [(&first, 32), (&second, 64), (&equal, 32)] {
        assert_eq!(
            *available(&db.engine_memory().unwrap().cache_capacity),
            capacity * MIB
        );
    }

    let others_before = [&second, &equal].map(|db| db.engine_memory().unwrap());
    let first_before = first.engine_memory().unwrap();
    payload(&first, 4 * MIB);
    let first_after = first.engine_memory().unwrap();
    assert!(
        first_after.write_buffers.usage > first_before.write_buffers.usage
            && first_after.shared_cache.usage > first_before.shared_cache.usage,
        "the written database's own figures grew"
    );
    for (db, before) in [&second, &equal].into_iter().zip(&others_before) {
        let after = db.engine_memory().unwrap();
        assert_eq!(after.shared_cache.usage, before.shared_cache.usage);
        assert_eq!(after.write_buffers.usage, before.write_buffers.usage);
    }
    for db in [first, second, equal] {
        db.close().unwrap();
    }
    for target in [&mut first_target, &mut second_target, &mut third_target] {
        target.cleanup().unwrap();
    }
}
