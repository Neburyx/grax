//! A backup of a quiet live store is a complete store of the source's lineage: it holds the rows
//! and the commit the report names, copies with the copy operation, is destroyed completely, and
//! is never put over an existing path. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use backup_support::{meta, names, quiet_source, Workspace};
use grax_storage::tables::{M_COMMIT_SEQ, M_STORAGE_ENGINE, SCHEMA_VERSION};
use grax_storage::{copy_database, destroy_database, Database, EngineIdentity};

#[test]
fn a_backup_opens_with_the_identity_the_cut_and_the_rows_of_its_source() {
    let work = Workspace::new("backup-quiet");
    let (source, backup) = (work.path("source"), work.path("backup"));
    let database = quiet_source(&source);
    let rows = database.store_rows_for_test().unwrap();
    let held_before = database.open_read_txn_count();

    let report = database.backup(&backup).unwrap();

    assert_eq!(report.database_id, database.database_id());
    assert_eq!(report.commit_seq, database.commit_seq().unwrap());
    assert_eq!(report.schema, SCHEMA_VERSION);
    assert_eq!(report.engine, EngineIdentity::RocksDb);
    assert_eq!(database.open_read_txn_count(), held_before);
    assert_eq!(work.names(), ["backup", "source"]);

    // What the directory holds: the engine's files and its empty lock, and no part of the way
    // there.
    let held = names(&backup);
    assert!(held.iter().any(|name| name == "CURRENT"), "{held:?}");
    assert!(
        !held
            .iter()
            .any(|name| name.starts_with("checkpoint") || name == "CURRENT.pending"),
        "{held:?}"
    );
    assert_eq!(std::fs::metadata(backup.join("LOCK")).unwrap().len(), 0);

    // The source goes on, and the backup stays at the cut.
    database.create_node(vec![], Default::default()).unwrap();
    assert_eq!(database.commit_seq().unwrap(), report.commit_seq + 1);
    let reopened = Database::open(&backup).unwrap();
    assert_eq!(reopened.database_id(), report.database_id);
    assert_eq!(reopened.commit_seq().unwrap(), report.commit_seq);
    let backup_rows = reopened.store_rows_for_test().unwrap();
    assert_eq!(backup_rows, rows);
    assert_eq!(meta(&backup_rows, M_STORAGE_ENGINE), b"rocksdb");
    assert_eq!(
        meta(&backup_rows, M_COMMIT_SEQ),
        report.commit_seq.to_be_bytes()
    );
}

#[test]
fn a_backup_copies_to_a_new_path_and_opens_with_equal_rows() {
    let work = Workspace::new("backup-copy");
    let (source, backup, copy) = (work.path("source"), work.path("backup"), work.path("copy"));
    let database = quiet_source(&source);
    let rows = database.store_rows_for_test().unwrap();
    let report = database.backup(&backup).unwrap();

    copy_database(&backup, &copy).unwrap();

    assert_eq!(work.names(), ["backup", "copy", "source"]);
    let copied = Database::open(&copy).unwrap();
    assert_eq!(copied.database_id(), report.database_id);
    assert_eq!(copied.commit_seq().unwrap(), report.commit_seq);
    assert_eq!(copied.store_rows_for_test().unwrap(), rows);
}

#[test]
fn destroying_a_backup_leaves_its_source_as_it_was() {
    let work = Workspace::new("backup-destroy");
    let (source, backup) = (work.path("source"), work.path("backup"));
    let database = quiet_source(&source);
    let rows = database.store_rows_for_test().unwrap();
    database.backup(&backup).unwrap();

    destroy_database(&backup).unwrap();

    assert_eq!(work.names(), ["source"]);
    assert_eq!(database.store_rows_for_test().unwrap(), rows);
    database.create_node(vec![], Default::default()).unwrap();
}

#[test]
fn an_existing_destination_is_refused_and_left_alone() {
    let work = Workspace::new("backup-exists");
    let (source, taken) = (work.path("source"), work.path("taken"));
    let database = quiet_source(&source);
    std::fs::create_dir(&taken).unwrap();
    std::fs::write(taken.join("keep"), b"kept").unwrap();
    let baseline = backup_support::Baseline::capture(&database);

    let error = database.backup(&taken).unwrap_err();

    assert!(error.to_string().contains("already exists"), "{error}");
    baseline.assert_untouched(&database, &work);
    assert_eq!(work.names(), ["source", "taken"]);
    assert_eq!(names(&taken), ["keep"]);
    assert_eq!(std::fs::read(taken.join("keep")).unwrap(), b"kept");
}
