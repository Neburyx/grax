//! The named workloads for a maintenance run, a backup and a close and reopen, and the union of
//! all five workloads' conformance, each run in a child process the parent waits for under a
//! bound and kills if it runs over.
//!
//! Limits: the gate configuration is a minimum budget only; resident readings are injected, or
//! read from `/proc/self/status` on Linux only; the 25 ms sampling cadence misses shorter peaks,
//! and the close and reopen windows are sampled every millisecond between marks that bracket
//! each call, not at the call's own boundaries, so a window can be missed (and then the witness
//! fails) and a sample may fall just outside it; engine figures cannot be read inside a close or
//! reopen; no timing is kept. These are
//! tests, not benchmarks, and the evidence matrix is not run.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod commit_matrix;
mod workload_support;

use grax_storage::{Database, FaultPlan, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use workload_support::{
    run_bounded_child, sibling, union_check, workload_backup, workload_close_reopen,
    workload_maintenance, workload_readers, workload_writes, Config, DONE,
};

/// Runs in the child of each scenario.
#[test]
fn lifecycle_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = std::path::PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let config = Config::gate();
    match scenario.as_str() {
        "maintenance" => workload_maintenance(&config, &path),
        "backup" => workload_backup(&config, &path),
        "close-reopen" => workload_close_reopen(&config, &path),
        "union" => {
            let reports = [
                ("writes", workload_writes(&config, &path)),
                (
                    "readers",
                    workload_readers(&config, &sibling(&path, "store-readers")),
                ),
                (
                    "maintenance",
                    workload_maintenance(&config, &sibling(&path, "store-maintenance")),
                ),
                (
                    "backup",
                    workload_backup(&config, &sibling(&path, "store-backup")),
                ),
                (
                    "close-reopen",
                    workload_close_reopen(&config, &sibling(&path, "store-close")),
                ),
            ];
            let named: Vec<_> = reports
                .iter()
                .map(|(name, report)| (*name, report))
                .collect();
            union_check(&named);
            std::process::exit(DONE);
        }
        _ => return,
    };
    std::process::exit(DONE);
}

fn run(scenario: &str, name: &str) {
    let (status, _output) = run_bounded_child("lifecycle_child_entrypoint", scenario, name);
    assert_eq!(status.code(), Some(DONE), "{status:?}");
}

#[test]
fn maintenance_with_a_contending_writer_stays_within_the_soft_ceiling_or_reports_drift() {
    run("maintenance", "workload-maintenance");
}

#[test]
fn a_backup_with_writes_offered_stays_within_the_soft_ceiling_or_reports_drift() {
    run("backup", "workload-backup");
}

#[test]
fn a_close_and_reopen_stays_within_the_soft_ceiling_or_reports_drift() {
    run("close-reopen", "workload-close-reopen");
}

#[test]
fn all_five_workloads_in_one_process_have_no_defect_and_nothing_incomplete() {
    run("union", "workload-union");
}

#[test]
fn the_fault_plan_constructor_takes_the_budget_it_is_given() {
    let config = Config::gate();
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("plan-config").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_and_config_for_test(
            path,
            FaultPlan::default(),
            config.limits(),
            config.memory(),
        )
    })
    .unwrap();
    let db = owned.handle();
    assert_eq!(db.governor().cap(), config.total_ceiling);
    let figures = db.engine_memory().unwrap().write_buffers;
    assert_eq!(figures.configured_limit, config.write_buffer_limit());
    // The write bound is the one supplied: a transaction past it is refused.
    let txn = db.begin_write().unwrap();
    let refused = (0..64).find_map(|_| {
        let props = std::collections::BTreeMap::from([(
            grax_core::PropKeyId(1),
            grax_core::Value::Bytes(vec![0; 256 * 1024]),
        )]);
        txn.create_node(vec![], props).err()
    });
    assert!(
        matches!(refused, Some(StorageError::WriteTooLarge { .. })),
        "{refused:?}"
    );
}

#[test]
fn a_window_with_a_sample_between_its_marks_passes_the_witness() {
    workload_support::require_window_sample(0, "close", 1);
}

#[test]
#[should_panic(expected = "no sample while the reopen ran")]
fn a_window_with_no_sample_between_its_marks_fails_the_witness() {
    workload_support::require_window_sample(1, "reopen", 0);
}
