//! The engine options every open runs with, and the record an open writes before it returns the
//! store: it changes no row, a failure or a kill inside it loses nothing, and it leaves no
//! growing set of files.
#![cfg(unix)]

mod record_support;

use std::path::Path;

use grax_storage::{
    CommitEffects, Database, EffectsSink, FaultPlan, FaultStatusKind, MemoryConfig, OpenRecordStep,
    StorageError, WriteLimits,
};
use record_support::{
    assert_aborted, first_batch, rows, run_child, second_batch, Scratch, DIR, SCENARIO,
};

const ENTRY: &str = "open_record_child_entrypoint";
const STEPS: [OpenRecordStep; 3] = [
    OpenRecordStep::BeforeWrite,
    OpenRecordStep::BeforeFlush,
    OpenRecordStep::AfterFlush,
];

/// What each injected failure must be reported as.
const WRITE_FAILED: &str = r#"Io("storage write failed")"#;
const COMMIT_FAILED: &str = r#"Io("storage commit failed")"#;
const FLUSH_FAILED: &str = r#"BackgroundFailure("flush")"#;

struct Sink;

impl EffectsSink for Sink {
    fn consume(&self, _effects: CommitEffects) {}
}

/// The child of this binary; without a scenario it does nothing.
#[test]
fn open_record_child_entrypoint() {
    let Ok(scenario) = std::env::var(SCENARIO) else {
        return;
    };
    let dir = std::path::PathBuf::from(std::env::var(DIR).unwrap());
    let store = dir.join("store");
    match scenario.as_str() {
        "write" => {
            let db = Database::open(&store).unwrap();
            second_batch(&db);
            db.settle_background_work_for_test().unwrap();
            std::fs::write(dir.join("written.rows"), rows(&db)).unwrap();
            std::process::abort();
        }
        "start" => {
            let db = Database::open(&store).unwrap();
            db.create_node(Vec::new(), Default::default()).unwrap();
            db.settle_background_work_for_test().unwrap();
            std::process::abort();
        }
        step => {
            let step = STEPS[step.parse::<usize>().unwrap()];
            let plan = FaultPlan::new();
            plan.arm_open_record_abort(step, dir.join("reached"));
            let _db = Database::open_with_fault_plan_for_test(&store, plan);
            panic!("the open did not end at {step:?}");
        }
    }
}

/// The value the engine's information log of the latest open gives for `name`.
fn logged(store: &Path, name: &str) -> String {
    let log = std::fs::read_to_string(store.join("LOG")).unwrap();
    let prefix = format!("Options.{name}: ");
    log.lines()
        .find_map(|line| line.split_once(&prefix).map(|(_, value)| value.to_owned()))
        .unwrap_or_else(|| panic!("{name} is not in the information log"))
}

fn assert_options_in_effect(store: &Path) {
    let trigger = grax_storage::RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES;
    for (name, value) in [
        ("track_and_verify_wals_in_manifest", "1".to_owned()),
        ("track_and_verify_wals", "1".to_owned()),
        // Absolute consistency.
        ("wal_recovery_mode", "1".to_owned()),
        ("atomic_flush", "1".to_owned()),
        ("max_total_wal_size", trigger.to_string()),
    ] {
        assert_eq!(logged(store, name), value, "{name}");
    }
    assert!(!is_null(&logged(store, "write_buffer_manager")));
}

fn is_null(pointer: &str) -> bool {
    matches!(pointer, "0x0" | "(nil)" | "0")
}

#[test]
fn a_create_and_an_open_run_with_both_log_tracking_options() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    let db = Database::create_recording_statistics_for_test(
        &store,
        WriteLimits::default(),
        MemoryConfig::default(),
        Box::new(Sink),
    )
    .unwrap();
    assert_options_in_effect(&store);
    assert!(!is_null(&logged(&store, "statistics")));
    drop(db);
    let db = Database::open(&store).unwrap();
    assert_options_in_effect(&store);
    drop(db);
}

fn meta_tables(db: &Database) -> usize {
    db.settle_background_work_for_test().unwrap();
    let files = db.live_table_files_for_test().unwrap();
    files.iter().filter(|file| file.family == "meta").count()
}

#[test]
fn an_open_writes_one_table_and_changes_no_row() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    let db = Database::create(&store).unwrap();
    first_batch(&db);
    let (before, sequence) = (rows(&db), db.commit_seq().unwrap());
    drop(db);

    // The first open also flushes what it replayed; the second has nothing to replay, so the one
    // table it adds is the record's.
    let db = Database::open(&store).unwrap();
    let held = meta_tables(&db);
    drop(db);
    let db = Database::open(&store).unwrap();
    assert_eq!(meta_tables(&db), held + 1);
    assert_eq!(rows(&db), before);
    assert_eq!(db.commit_seq().unwrap(), sequence);
    drop(db);
}

#[test]
fn a_refused_schema_gets_no_record() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    let db = Database::create(&store).unwrap();
    db.tamper_schema_version_for_test(1).unwrap();
    drop(db);
    let refuse = || {
        let error = Database::open(&store).err().unwrap();
        assert!(
            matches!(error, StorageError::MigrationRequired { .. }),
            "{error:?}"
        );
        std::fs::read_dir(&store)
            .unwrap()
            .filter(|entry| {
                let name = entry.as_ref().unwrap().file_name();
                name.to_string_lossy().ends_with(".sst")
            })
            .count()
    };
    // The first refused open replays the log into tables; a later one has nothing left to write.
    let held = refuse();
    assert_eq!(refuse(), held);
}

#[test]
fn a_failed_record_fails_the_open_and_the_same_process_opens_the_store_again() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    let db = Database::create(&store).unwrap();
    first_batch(&db);
    let (before, sequence) = (rows(&db), db.commit_seq().unwrap());
    drop(db);

    // Each failure is injected in place of the call it names. The one after the flush stands for an
    // open that fails once its record is already durable; it is reported as a flush failure
    // although the flush is done.
    let mut plans: Vec<_> = STEPS
        .into_iter()
        .zip([WRITE_FAILED, FLUSH_FAILED, FLUSH_FAILED])
        .map(|(step, expected)| {
            let plan = FaultPlan::new();
            plan.arm_open_record_failure(step);
            (plan, expected)
        })
        .collect();
    // The record's own commit failing as the engine reports a failed write.
    let plan = FaultPlan::new();
    plan.arm_next_commit_failure_with_status(FaultStatusKind::Io, "IO error: injected");
    plans.push((plan, COMMIT_FAILED));

    for (plan, expected) in plans {
        let error = Database::open_with_fault_plan_for_test(&store, plan)
            .err()
            .unwrap();
        assert_eq!(format!("{error:?}"), expected);
        let db = Database::open(&store).unwrap();
        assert_eq!(rows(&db), before);
        assert_eq!(db.commit_seq().unwrap(), sequence);
        drop(db);
    }
}

#[test]
fn a_kill_inside_the_record_loses_nothing() {
    for killed_before in [false, true] {
        for (index, step) in STEPS.into_iter().enumerate() {
            let scratch = Scratch::new();
            let store = scratch.join("store");
            let db = Database::create(&store).unwrap();
            first_batch(&db);
            let mut complete = rows(&db);
            drop(db);
            if killed_before {
                assert_aborted(run_child(ENTRY, "write", &scratch.0));
                complete = std::fs::read_to_string(scratch.join("written.rows")).unwrap();
            }

            assert_aborted(run_child(ENTRY, &index.to_string(), &scratch.0));
            assert!(scratch.join("reached").exists(), "{step:?} was not reached");
            let db = Database::open(&store).unwrap();
            assert_eq!(rows(&db), complete, "{step:?} {killed_before}");
            db.verify_consistency_for_test().unwrap();
        }
    }
}

#[test]
fn twenty_killed_starts_keep_one_log_one_manifest_and_at_most_two_options_files() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    drop(Database::create(&store).unwrap());
    for start in 1..=20u64 {
        assert_aborted(run_child(ENTRY, "start", &scratch.0));
        let names: Vec<String> = std::fs::read_dir(&store)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        let count = |matches: &dyn Fn(&str) -> bool| names.iter().filter(|n| matches(n)).count();
        assert_eq!(count(&|n| n.ends_with(".log")), 1, "{start}: {names:?}");
        assert_eq!(
            count(&|n| n.starts_with("MANIFEST-")),
            1,
            "{start}: {names:?}"
        );
        assert!(
            count(&|n| n.starts_with("OPTIONS-")) <= 2,
            "{start}: {names:?}"
        );
    }
    assert_eq!(Database::open(&store).unwrap().node_count().unwrap(), 20);
}
