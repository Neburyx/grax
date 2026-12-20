//! A flush or a compaction that the engine itself cannot complete is a typed failure that leaves
//! the store consistent, reopenable and maintainable. The failure is made real by planting a
//! directory where the engine must create its next table files.

mod maintenance_support;

use grax_storage::{LiveTableFile, MaintenanceError, MaintenanceOutcome, StorageError};
use maintenance_support::{
    assert_live_handle_recovered, assert_no_engine_text, assert_reopened_whole, create, intersect,
    intersecting_level_zero_pairs, names, plant_blockers, storage_error,
    with_overlapping_level_zero_files, zero, ROWS,
};

fn file(start: Option<u8>, end: Option<u8>) -> LiveTableFile {
    LiveTableFile {
        family: "nodes".to_owned(),
        name: "/000001.sst".to_owned(),
        level: 0,
        start_key: start.map(|key| vec![key]),
        end_key: end.map(|key| vec![key]),
    }
}

#[test]
fn files_intersect_when_their_known_ranges_share_a_key() {
    assert!(intersect(&file(Some(0), Some(5)), &file(Some(5), Some(9))));
    assert!(intersect(&file(Some(2), Some(3)), &file(Some(0), Some(9))));
    assert!(!intersect(&file(Some(0), Some(5)), &file(Some(6), Some(9))));
    assert!(!intersect(&file(Some(6), Some(9)), &file(Some(0), Some(5))));
    assert!(!intersect(&file(None, Some(5)), &file(Some(0), Some(9))));
    assert!(!intersect(&file(Some(0), Some(5)), &file(Some(0), None)));
}

#[test]
fn reopening_around_a_rewrite_leaves_two_overlapping_level_zero_files() {
    let store = with_overlapping_level_zero_files(create(
        "engine-failure-overlap",
        &grax_storage::FaultPlan::new(),
    ));
    let files = store.owned.handle().live_table_files_for_test().unwrap();

    // The seam lists in family then name order.
    let mut sorted: Vec<_> = files.iter().map(|f| (&f.family, &f.name)).collect();
    sorted.sort();
    assert_eq!(
        sorted,
        files
            .iter()
            .map(|f| (&f.family, &f.name))
            .collect::<Vec<_>>()
    );
    // Node keys are the 8-byte big-endian ids 0 to ROWS - 1, so every node file spans them all.
    let nodes: Vec<_> = files.iter().filter(|f| f.family == "nodes").collect();
    assert_eq!(nodes.len(), 2);
    for node_file in nodes {
        assert_eq!(node_file.level, 0);
        assert_eq!(
            node_file.start_key.as_deref(),
            Some(&0u64.to_be_bytes()[..])
        );
        assert_eq!(
            node_file.end_key.as_deref(),
            Some(&((ROWS as u64) - 1).to_be_bytes()[..])
        );
    }
    assert_eq!(intersecting_level_zero_pairs(&files, "nodes"), 1);
    store.owned.close().unwrap();
}

#[test]
fn without_blockers_the_same_store_compacts_its_overlapping_files() {
    let store = with_overlapping_level_zero_files(create(
        "engine-failure-control",
        &grax_storage::FaultPlan::new(),
    ));
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    assert_eq!(
        intersecting_level_zero_pairs(&db.live_table_files_for_test().unwrap(), "nodes"),
        1
    );
    let outcome = db.maintain_with(zero()).unwrap();
    assert_eq!(
        outcome.end,
        grax_storage::MaintenanceEnd::Completed(MaintenanceOutcome::WorkPerformed)
    );
    let compacted = db.live_table_files_for_test().unwrap();
    assert_eq!(intersecting_level_zero_pairs(&compacted, "nodes"), 0);
    // The compaction moved the rows out of level 0 and did not lose them.
    let node_files: Vec<_> = compacted
        .iter()
        .filter(|file| file.family == "nodes")
        .collect();
    assert!(!node_files.is_empty() && node_files.iter().all(|file| file.level > 0));
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    store.owned.close().unwrap();
}

#[test]
fn a_flush_the_engine_cannot_complete_is_typed_and_changes_no_file() {
    let store = create("engine-failure-flush", &grax_storage::FaultPlan::new());
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    // Every write is still in the memtable: no table file exists yet.
    assert!(names(db).is_empty());
    let mut blockers = plant_blockers(&store.path);
    let figure_reads = db.maintenance_figure_reads_for_test();

    let before = names(db);
    let error = storage_error(db.maintain_with(zero()));
    let after = names(db);
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads);

    assert!(
        matches!(&error, StorageError::BackgroundFailure("flush")),
        "{error:?}"
    );
    assert_no_engine_text(&error, "sst");
    assert_eq!(after, before);
    assert_live_handle_recovered(db, &rows);
    // The claim was released: a later run is not refused as already running.
    assert!(!matches!(
        db.maintain_with(zero()),
        Err(MaintenanceError::Busy(_))
    ));
    blockers.remove();
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_compaction_the_engine_cannot_complete_is_typed_and_leaves_the_store_whole() {
    let store = with_overlapping_level_zero_files(create(
        "engine-failure-compaction",
        &grax_storage::FaultPlan::new(),
    ));
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    // The precondition, before any blocker: two level-0 files of one family share keys, so a
    // compaction has to write a new file.
    assert_eq!(
        intersecting_level_zero_pairs(&db.live_table_files_for_test().unwrap(), "nodes"),
        1
    );
    let mut blockers = plant_blockers(&store.path);
    let figure_reads = db.maintenance_figure_reads_for_test();
    // Nothing is pending to flush and no compaction before the failing one can write a file, so
    // the same call must leave the same table files. An earlier family's compaction may move a
    // file to a deeper level without rewriting it, so the levels are not compared; the failing
    // family's own files, with their levels and keys, must be exactly as they were. The error
    // carries no family, so this proves the targeted overlapping node family's files are
    // unchanged, not that the engine named it.
    let files = names(db);
    let nodes_files = |db: &grax_storage::Database| {
        db.live_table_files_for_test()
            .unwrap()
            .into_iter()
            .filter(|file| file.family == "nodes")
            .collect::<Vec<_>>()
    };
    let nodes_before = nodes_files(db);

    let error = storage_error(db.maintain_with(zero()));

    assert_eq!(names(db), files);
    assert_eq!(nodes_files(db), nodes_before);
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads);
    assert!(
        matches!(&error, StorageError::BackgroundFailure("compaction")),
        "{error:?}"
    );
    assert_no_engine_text(&error, "sst");
    assert_live_handle_recovered(db, &rows);
    assert!(!matches!(
        db.maintain_with(zero()),
        Err(MaintenanceError::Busy(_))
    ));
    blockers.remove();
    assert_reopened_whole(store, &rows);
}

/// The planted directories (blocker-shaped table-file names) in the store's directory.
fn planted(store: &std::path::Path) -> usize {
    std::fs::read_dir(store)
        .unwrap()
        .filter(|entry| {
            let entry = entry.as_ref().unwrap();
            entry.path().is_dir() && entry.file_name().to_string_lossy().ends_with(".sst")
        })
        .count()
}

#[test]
fn planted_blockers_are_removed_when_the_guard_drops_or_is_told_to() {
    let store = create("engine-failure-guard", &grax_storage::FaultPlan::new());
    assert_eq!(planted(&store.path), 0);
    {
        let _guard = plant_blockers(&store.path);
        assert_eq!(planted(&store.path), 64);
    }
    assert_eq!(planted(&store.path), 0);
    let mut guard = plant_blockers(&store.path);
    assert_eq!(planted(&store.path), 64);
    guard.remove();
    assert_eq!(planted(&store.path), 0);
    store.owned.close().unwrap();
}

#[test]
fn a_failed_checked_removal_keeps_the_remaining_directories_recorded_for_the_drop() {
    let store = create(
        "engine-failure-guard-failure",
        &grax_storage::FaultPlan::new(),
    );
    let mut guard = plant_blockers(&store.path);
    // A file inside the fifth directory makes its removal fail.
    let stuck = guard.paths().get(4).cloned().unwrap();
    std::fs::write(stuck.join("held"), b"x").unwrap();

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| guard.remove()));

    // Observe, then take the marker away before asserting, so a failed assertion below cannot
    // leave a non-empty directory the guard cannot remove.
    let (on_disk, recorded, last) = (
        planted(&store.path),
        guard.paths().len(),
        guard.paths().get(4).cloned(),
    );
    std::fs::remove_file(stuck.join("held")).unwrap();
    assert!(result.is_err());
    // Removal runs from the last recorded directory, so the first five (the stuck one among them)
    // are still on disk and still recorded.
    assert_eq!(on_disk, 5);
    assert_eq!(recorded, 5);
    assert_eq!(last, Some(stuck));
    drop(guard);
    assert_eq!(planted(&store.path), 0);
    store.owned.close().unwrap();
}
