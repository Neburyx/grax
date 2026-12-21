//! The engine is bound to the configured store budget and keeps accepting writes under it. Each
//! scenario runs in a child process the parent waits for under a bound, so a write that stalls and
//! never resumes fails the test instead of hanging it.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;

use commit_matrix::process::{spawn_child, terminate_within, BOUND};
use grax_core::{PropKeyId, Value};
use grax_storage::{CommitEffects, Database, EffectsSink, MemoryConfig, WriteLimits};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;

struct Discard;
impl EffectsSink for Discard {
    fn consume(&self, _effects: CommitEffects) {}
}

const MIB: usize = 1 << 20;
/// Exit code of a child that ran its whole scenario.
const DONE: i32 = 42;

fn memory(store_cache: usize) -> MemoryConfig {
    MemoryConfig {
        total_ceiling: 1 << 30,
        store_cache,
        ..MemoryConfig::default()
    }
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

/// Runs in the child: creates a store with the budget named by the scenario, then commits
/// transactions that each hold more than the write-buffer limit in one family, then one more.
#[test]
fn engine_budget_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let Some(budget) = scenario.strip_prefix("budget-") else {
        return;
    };
    let budget_mib: usize = budget.parse().expect("a budget in MiB");
    let path = std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB");
    let config = memory(budget_mib * MIB);
    assert_eq!(config.write_buffer_percent, 25);
    let limit = config.store_cache / 4;
    let db = Database::create_recording_statistics_for_test(
        &path,
        WriteLimits::default(),
        config,
        Box::new(Discard),
    )
    .expect("child create");

    let figures = db.engine_memory().expect("engine figures");
    assert_eq!(figures.shared_cache.configured_capacity, config.store_cache);
    assert_eq!(figures.write_buffers.configured_limit, limit);

    let mut overshot = false;
    for _ in 0..3 {
        commit_payload(&db, limit + 2 * MIB);
        let after = db.engine_memory().expect("engine figures").write_buffers;
        assert_eq!(
            after.overshoot,
            after.usage.saturating_sub(after.configured_limit)
        );
        overshot |= after.overshoot > 0;
    }
    // The workload did put the manager over its limit (the case this check exists for), the
    // manager asked the engine to flush, and the writes carried on regardless.
    assert!(overshot, "no commit left the manager above its limit");
    assert!(
        db.manager_flush_requests_for_test() > 0,
        "the manager never asked for a flush"
    );
    // The flushes the manager asked for finish, leave table files for the family, and the next
    // commit is accepted.
    db.settle_background_work_for_test()
        .expect("flushes settle");
    let tables = db.live_table_files_for_test().expect("table files");
    assert!(
        tables.iter().any(|file| file.family == "nodes"),
        "no flushed table file for the nodes family: {tables:?}"
    );
    commit_payload(&db, 1);
    db.commit_seq().expect("the store still answers");
    std::process::exit(DONE);
}

fn run(name: &str, budget_mib: usize) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let running = spawn_child(
        &authority,
        "engine_budget_child_entrypoint",
        &format!("budget-{budget_mib}"),
    );
    let terminated = terminate_within(running, BOUND);
    assert_eq!(
        terminated.status().code(),
        Some(DONE),
        "{:?}",
        terminated.status()
    );
}

#[test]
fn writes_larger_than_the_buffer_limit_make_progress_at_the_default_budget() {
    run("engine-budget-default", 256);
}

#[test]
fn writes_larger_than_the_buffer_limit_make_progress_at_the_minimum_budget() {
    run("engine-budget-minimum", 16);
}

#[test]
fn created_and_reopened_stores_report_the_budget_they_were_given() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-budget-figures").unwrap();
    let config = memory(32 * MIB);
    let db = Database::create_with_config(
        target.path(),
        WriteLimits::default(),
        config,
        Box::new(Discard),
    )
    .unwrap();
    let created = db.engine_memory().unwrap();
    db.close().unwrap();
    let db = Database::open_with_config(
        target.path(),
        WriteLimits::default(),
        config,
        Box::new(Discard),
    )
    .unwrap();
    let reopened = db.engine_memory().unwrap();
    for figures in [created, reopened] {
        assert_eq!(figures.shared_cache.configured_capacity, 32 * MIB);
        assert_eq!(figures.write_buffers.configured_limit, 8 * MIB);
        assert_eq!(figures.write_buffers.configured_family_buffer, 8 * MIB / 32);
        assert!(figures.shared_cache.pinned_usage <= figures.shared_cache.usage);
        assert_eq!(figures.write_buffers.overshoot, 0);
    }
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_non_default_write_buffer_percentage_reaches_the_engine_on_create_and_reopen() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-budget-percent").unwrap();
    let config = MemoryConfig {
        write_buffer_percent: 50,
        ..memory(32 * MIB)
    };
    let db = Database::create_with_config(
        target.path(),
        WriteLimits::default(),
        config,
        Box::new(Discard),
    )
    .unwrap();
    let created = db.memory_accounting().unwrap();
    db.close().unwrap();
    let db = Database::open_with_config(
        target.path(),
        WriteLimits::default(),
        config,
        Box::new(Discard),
    )
    .unwrap();
    let reopened = db.memory_accounting().unwrap();
    for accounting in [created, reopened] {
        assert_eq!(accounting.governor_ceiling, config.total_ceiling);
        assert!(accounting.governor_in_use >= config.store_cache);
        assert_eq!(accounting.engine.shared_cache.configured_capacity, 32 * MIB);
        assert_eq!(accounting.engine.write_buffers.configured_limit, 16 * MIB);
        assert_eq!(
            accounting.engine.write_buffers.configured_family_buffer,
            16 * MIB / 32
        );
    }
    db.close().unwrap();
    target.cleanup().unwrap();
}
