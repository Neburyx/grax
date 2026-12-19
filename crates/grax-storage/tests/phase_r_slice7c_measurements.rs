#![forbid(unsafe_code)]

use grax_core::{LabelId, PropKeyId, RelTypeId, Value};
use grax_storage::{
    database_physical_bytes, Database, LifecycleMeasurements, MeasurementAvailability,
    SegmentOutcome, SpaceReport, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

fn temp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().canonicalize().unwrap().join(format!(
        "grax-r7c-{tag}-{}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ))
}

/// The bytes of a store directory, which holds regular files only.
fn sum_of_files(store: &std::path::Path) -> u64 {
    std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap())
        .inspect(|metadata| assert!(metadata.is_file()))
        .map(|metadata| metadata.len())
        .sum()
}

/// The bytes of the top-level regular `<digits>.log` files of a store directory.
fn wal_sum(store: &std::path::Path) -> u64 {
    std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| {
            let name = entry.file_name().into_string().unwrap_or_default();
            name.strip_suffix(".log").is_some_and(|digits| {
                !digits.is_empty()
                    && digits.bytes().all(|byte| byte.is_ascii_digit())
                    && digits.parse::<u64>().is_ok()
            })
        })
        .map(|entry| entry.metadata().unwrap())
        .filter(|metadata| metadata.is_file())
        .map(|metadata| metadata.len())
        .sum()
}

#[test]
fn lifecycle_measurement_compatibility_signatures_are_exact() {
    let _: fn(&Database) -> Result<LifecycleMeasurements, StorageError> =
        Database::lifecycle_measurements;
    let _: fn(&Database) -> Result<SpaceReport, StorageError> = Database::space_report_for_test;
    let _: fn(&Database) -> Result<u64, StorageError> = Database::backend_stored_bytes_for_test;
    fn physical_path(path: &std::path::Path) -> Result<u64, StorageError> {
        database_physical_bytes(path)
    }
    let _: fn(&std::path::Path) -> Result<u64, StorageError> = physical_path;
}

/// A store's size is the sum of its files. It is read with the database closed, when nothing is
/// writing them.
#[test]
fn closed_store_physical_bytes_are_the_sum_of_its_files() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("closed-store").unwrap());
    let path = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    owned
        .handle()
        .create_node(Vec::new(), BTreeMap::new())
        .unwrap();
    drop(owned);

    let expected = sum_of_files(&path);
    assert!(expected > 0);
    assert_eq!(database_physical_bytes(&path).unwrap(), expected);
    authority.checked_cleanup().unwrap();
}

#[test]
fn unified_live_measurements_preserve_compatibility_values_and_report_wal_bytes() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unified-live").unwrap());
    let path = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let database = owned.handle();
    let label = LabelId(7);
    let prop = PropKeyId(9);
    let mut first_props = BTreeMap::new();
    first_props.insert(prop, Value::Int(11));
    let first = database.create_node(vec![label], first_props).unwrap();
    let mut second_props = BTreeMap::new();
    second_props.insert(prop, Value::Int(12));
    let second = database.create_node(vec![label], second_props).unwrap();
    database
        .create_edge(first, second, RelTypeId(3), BTreeMap::new())
        .unwrap();
    database
        .create_edge(first, first, RelTypeId(3), BTreeMap::new())
        .unwrap();
    let job = database.create_index(label, prop).unwrap();
    loop {
        match database.run_index_job_segment(job, 1).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("fresh index job must reach completion"),
        }
    }

    let wal_before = wal_sum(&path);
    let measurements = database.lifecycle_measurements().unwrap();
    assert_eq!(
        wal_before,
        wal_sum(&path),
        "the log files changed while measuring"
    );
    assert!(measurements.logical.node_records > 0);
    assert!(measurements.logical.edge_records > 0);
    assert!(measurements.logical.b_adjacency > 0);
    assert!(measurements.logical.e_pair_index > 0);
    assert!(measurements.logical.degree_counters > 0);
    assert!(measurements.logical.label_index > 0);
    assert!(measurements.logical.stats_meta > 0);
    assert!(measurements.logical.prop_index > 0);
    assert_eq!(
        measurements.physical_bytes,
        database_physical_bytes(&path).unwrap()
    );
    assert_eq!(
        measurements.logical,
        database.space_report_for_test().unwrap()
    );
    assert_eq!(
        measurements.backend_stored_bytes,
        MeasurementAvailability::Available(database.backend_stored_bytes_for_test().unwrap())
    );
    let live_and_files = MeasurementAvailability::Available(0);
    assert_eq!(measurements.backend_live_bytes, live_and_files);
    assert!(wal_before > 0);
    assert_eq!(
        measurements.wal_bytes,
        MeasurementAvailability::Available(wal_before)
    );
    assert_eq!(measurements.store_file_count, live_and_files);

    owned.close().unwrap();
}

#[cfg(unix)]
#[test]
fn live_measurements_use_the_admitted_canonical_target_behind_an_ancestor_alias() {
    use std::os::unix::fs::symlink;

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("live-alias-database").unwrap(),
    );
    let canonical_path = authority.path().unwrap();
    let canonical_parent = canonical_path
        .parent()
        .expect("reserved database path always has its sandbox parent")
        .to_path_buf();
    let root = temp_path("live-alias-root");
    let alias_parent = root.join("alias");
    std::fs::create_dir_all(&root).unwrap();
    symlink(&canonical_parent, &alias_parent).unwrap();
    let alias_path = alias_parent.join("database.graxdb");

    let owned =
        OwnedTemporaryDatabase::create(&authority, |_path| Database::create(&alias_path)).unwrap();
    let database = owned.handle();
    let public_error = database_physical_bytes(&alias_path).unwrap_err();
    assert!(
        public_error.to_string().contains("through symlink"),
        "public caller path must retain the no-alias boundary: {public_error}"
    );
    let wal_before = wal_sum(&canonical_path);
    let measurements = database.lifecycle_measurements().unwrap();
    // The database is open and idle: nothing has been flushed or compacted.
    let expected = sum_of_files(&canonical_path);
    assert_eq!(measurements.physical_bytes, expected);
    assert_eq!(wal_before, wal_sum(&canonical_path));
    assert_eq!(
        measurements.wal_bytes,
        MeasurementAvailability::Available(wal_before)
    );

    owned.close().unwrap();
    std::fs::remove_file(alias_parent).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn neutral_directory_physical_bytes_sum_nested_regular_files() {
    let root = temp_path("directory");
    std::fs::create_dir_all(root.join("one/two")).unwrap();
    std::fs::write(root.join("top"), b"123").unwrap();
    std::fs::write(root.join("one/middle"), b"4567").unwrap();
    std::fs::write(root.join("one/two/deep"), b"89012").unwrap();

    assert_eq!(database_physical_bytes(&root).unwrap(), 12);

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn valid_zero_length_file_and_directory_are_not_errors() {
    let file = temp_path("empty-file");
    let directory = temp_path("empty-directory");
    std::fs::write(&file, []).unwrap();
    std::fs::create_dir(&directory).unwrap();

    assert_eq!(database_physical_bytes(&file).unwrap(), 0);
    assert_eq!(database_physical_bytes(&directory).unwrap(), 0);

    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn directory_measurement_does_not_follow_an_external_alias() {
    use std::os::unix::fs::symlink;

    let root = temp_path("alias-root");
    let outside = temp_path("alias-outside");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("inside"), b"inside").unwrap();
    std::fs::write(&outside, vec![b'x'; 4096]).unwrap();
    symlink(&outside, root.join("external-alias")).unwrap();

    assert_eq!(database_physical_bytes(&root).unwrap(), 6);
    assert_eq!(std::fs::metadata(&outside).unwrap().len(), 4096);

    std::fs::remove_dir_all(root).unwrap();
    std::fs::remove_file(outside).unwrap();
}

#[cfg(windows)]
#[test]
fn windows_directory_measurement_does_not_follow_an_external_reparse_point() {
    use std::os::windows::fs::symlink_file;

    let root = temp_path("windows-alias-root");
    let outside = temp_path("windows-alias-outside");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("inside"), b"inside").unwrap();
    std::fs::write(&outside, vec![b'x'; 4096]).unwrap();
    match symlink_file(&outside, root.join("external-alias")) {
        Ok(()) => {
            assert_eq!(database_physical_bytes(&root).unwrap(), 6);
            assert_eq!(std::fs::metadata(&outside).unwrap().len(), 4096);
        }
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {}
        Err(error) => panic!("create Windows file symlink: {error}"),
    }

    std::fs::remove_dir_all(root).unwrap();
    std::fs::remove_file(outside).unwrap();
}

#[test]
fn missing_measurement_is_an_error_not_zero() {
    let missing = temp_path("missing");
    assert!(matches!(
        database_physical_bytes(missing),
        Err(StorageError::Io(_))
    ));
}

#[cfg(unix)]
#[test]
fn unsupported_measurement_root_is_an_error_not_zero() {
    let fifo = temp_path("fifo");
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use rustix::fs::{mkfifoat, Mode, CWD};
        mkfifoat(CWD, &fifo, Mode::from_raw_mode(0o600)).unwrap();
    }
    #[cfg(target_vendor = "apple")]
    assert!(std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    assert!(matches!(
        database_physical_bytes(&fifo),
        Err(StorageError::Io(_))
    ));
    std::fs::remove_file(fifo).unwrap();
}
