//! A store written with the engine's own table settings, as earlier builds wrote theirs, then used
//! with the designed ones: the old files stay readable and mix with new ones, and rows still in the
//! log are recovered into files with the designed settings.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use grax_storage::{
    copy_database, Database, MemoryConfig, RecoveryConfig, TableSettingsForTest, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;

mod commit_matrix;
mod engine_options_support;

use commit_matrix::Rows;
use engine_options_support::{
    change_nodes, entries_and_filter, field, full_filter, overlap, seed, table_creations, LARGE,
    LZ4_FILE, RAW_FILE, SCANNED,
};

/// A live table file: its family and its name.
type Files = BTreeSet<(String, String)>;

fn live(db: &Database) -> Files {
    db.live_table_files_for_test()
        .unwrap()
        .into_iter()
        .map(|file| (file.family, file.name))
        .collect()
}

/// Creates, or opens, a store the way an earlier build would have left it: the engine's own table
/// settings, and no compaction to replace what the test records.
fn previous(path: &Path, create: bool) -> Database {
    let open = if create {
        Database::create_with_table_settings_for_test
    } else {
        Database::open_with_table_settings_for_test
    };
    open(
        path,
        TableSettingsForTest::Previous,
        false,
        WriteLimits::default(),
        MemoryConfig::default(),
        RecoveryConfig::default(),
    )
    .unwrap()
}

/// An ordinary open lets the engine rewrite bottom-level files on its own, so what follows one is
/// only about an old store while some old file of a family with large blocks of rows is still live.
fn assert_old_data_live(db: &Database, old: &Files, at: &str) {
    let live = live(db);
    let mut kept = live.intersection(old);
    assert!(
        kept.any(|(family, _)| LARGE.contains(&family.as_str())),
        "no old data file is live {at}: {live:?}"
    );
}

fn assert_rows(db: &Database, expected: &Rows, at: &str) {
    assert!(db.store_rows_for_test().unwrap() == *expected, "rows {at}");
    db.verify_consistency_for_test().unwrap();
}

#[test]
fn an_old_store_reads_and_mixes_with_the_designed_settings() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-options-old").unwrap();
    let mut backup = TemporaryDatabaseTarget::reserve("engine-options-old-backup").unwrap();
    let mut copy = TemporaryDatabaseTarget::reserve("engine-options-old-copy").unwrap();
    let path = target.path().to_path_buf();

    // Files at the bottom level and above it, all with the previous settings.
    let db = previous(&path, true);
    let rows = seed(&db);
    db.flush_for_test().unwrap();
    overlap(&db, &rows, 1);
    db.flush_for_test().unwrap();
    db.maintain().unwrap();
    change_nodes(&db, &rows, 2);
    db.flush_for_test().unwrap();
    let old = live(&db);
    let written = db.store_rows_for_test().unwrap();
    drop(db);

    // Before any other open, the log shows that these files are of the old kind.
    let events = table_creations(&path);
    let mut with_lz4 = BTreeSet::new();
    for (family, name) in &old {
        let number: u64 = name
            .trim_start_matches('/')
            .trim_end_matches(".sst")
            .parse()
            .unwrap();
        let event = &events[&number];
        assert_eq!(entries_and_filter(event).1, 0, "{family} {name}");
        let codecs = field(event, "compression").unwrap();
        assert!(
            [LZ4_FILE, RAW_FILE].contains(&codecs),
            "{family} {name}: {codecs}"
        );
        if codecs == LZ4_FILE {
            with_lz4.insert(family.as_str());
        }
    }
    for family in LARGE {
        assert!(with_lz4.contains(family), "{family}");
    }

    let db = Database::open_uncompacted_for_test(&path, true).unwrap();
    let opened = live(&db);
    assert!(
        old.is_subset(&opened),
        "an old file was rewritten by the open"
    );
    // The open rewrites the schema row and flushes `meta`.
    assert!(
        opened.difference(&old).all(|(family, _)| family == "meta"),
        "{:?}",
        opened.difference(&old)
    );
    assert_rows(
        &db,
        &written,
        "on the first open with the designed settings",
    );

    change_nodes(&db, &rows, 3);
    db.flush_for_test().unwrap();
    let both = live(&db);
    assert!(old.is_subset(&both));
    assert!(both.difference(&old).any(|(family, _)| family == "nodes"));
    db.maintain().unwrap();
    let mixed = live(&db);
    assert!(
        old.intersection(&mixed).next().is_some(),
        "no old file is left"
    );
    assert!(
        old.difference(&mixed).next().is_some(),
        "no old file was compacted"
    );
    assert!(mixed.difference(&old).any(|(family, _)| family != "meta"));
    let expected = db.store_rows_for_test().unwrap();
    assert!(expected != written);
    drop(db);

    let db = Database::open(&path).unwrap();
    assert_rows(&db, &expected, "after a reopen");
    assert_old_data_live(&db, &old, "before the backup");
    db.backup(backup.path()).unwrap();
    assert_old_data_live(&db, &old, "before the close that the copy follows");
    drop(db);
    copy_database(&path, copy.path()).unwrap();
    for (store, at) in [
        (backup.path(), "in the backup"),
        (copy.path(), "in the copy"),
    ] {
        let db = Database::open(store).unwrap();
        assert_rows(&db, &expected, at);
    }
    let db = Database::open(&path).unwrap();
    db.maintain().unwrap();
    assert_rows(&db, &expected, "after maintenance");
    drop(db);

    target.cleanup().unwrap();
    backup.cleanup().unwrap();
    copy.cleanup().unwrap();
}

#[cfg(unix)]
mod unclean {
    use super::*;
    use crate::commit_matrix::process::{
        assert_killed, await_marker, publish, publish_baseline, read_baseline, read_published,
        spawn_child, Published, BASELINE, BOUND,
    };
    use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority};
    use std::time::Duration;

    const HELD: &str = "held";
    const BEFORE: &str = "before.files";

    /// The table files on disk, the table files the logs record creating, and the bytes held by the
    /// write-ahead log.
    fn on_disk(path: &Path) -> (BTreeSet<String>, BTreeMap<u64, String>, u64) {
        let mut tables = BTreeSet::new();
        let mut log_bytes = 0;
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            if name.ends_with(".sst") {
                tables.insert(name);
            } else if name.ends_with(".log") {
                log_bytes += entry.metadata().unwrap().len();
            }
        }
        (tables, table_creations(path), log_bytes)
    }

    /// The names and numbers alone, as the child hands them to the parent.
    fn summary(path: &Path) -> String {
        let (tables, events, _) = on_disk(path);
        format!("{tables:?} {:?}", events.keys().collect::<Vec<_>>())
    }

    /// As the child of the test below, writes rows that stay in the log and waits to be killed;
    /// otherwise passes without doing anything.
    #[test]
    fn old_store_child_entrypoint() {
        if std::env::var("GRAX_CRASH_SCENARIO").is_err() {
            return;
        }
        let path = std::path::PathBuf::from(std::env::var("GRAX_CRASH_DB").unwrap());
        let db = previous(&path, false);
        let rows = seed_more(&db);
        publish(&path, BEFORE, rows.as_bytes());
        publish_baseline(&path, &db);
        publish(&path, HELD, b"");
        // Long enough to be killed; a child nobody kills ends on its own with a code.
        std::thread::sleep(Duration::from_secs(120));
        std::process::exit(3);
    }

    /// Records what is on disk once the store is open, then writes a little: far less than a write
    /// buffer, so nothing flushes it.
    fn seed_more(db: &Database) -> String {
        let path = std::env::var("GRAX_CRASH_DB").unwrap();
        let before = summary(Path::new(&path));
        let write = db.begin_write().unwrap();
        for _ in 0..1_200 {
            write
                .create_node(vec![grax_core::LabelId(1)], Default::default())
                .unwrap();
        }
        write.commit().unwrap();
        before
    }

    #[test]
    fn rows_left_in_the_log_are_recovered_into_files_with_the_designed_settings() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("engine-options-log").unwrap(),
        );
        let path = authority.path().unwrap();
        let db = previous(&path, true);
        let rows = seed(&db);
        db.flush_for_test().unwrap();
        overlap(&db, &rows, 1);
        db.flush_for_test().unwrap();
        drop(db);

        let published = Published::new(&path, &[HELD, BEFORE, BASELINE]);
        let running = spawn_child(&authority, "unclean::old_store_child_entrypoint", "1");
        let running = await_marker(running, &path, HELD, BOUND);
        let terminated = running.kill_and_wait().expect("the child must end");
        assert_killed(terminated.status());
        let authority = terminated.into_authority();

        // The rows are in the log only: no table file and no creation appeared since they began.
        let before = read_published(&path, BEFORE).unwrap();
        assert_eq!(summary(&path).into_bytes(), before);
        let (_, old_events, log_bytes) = on_disk(&path);
        assert!(log_bytes > 0);
        let expected = read_baseline(&path);
        drop(published);

        // Compaction is off so that every new file is one recovery, or the open, wrote.
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::open_uncompacted_for_test(path, true)
        })
        .expect("reopen after the kill");
        assert_rows(owned.handle(), &expected, "recovered from the log");

        let events = table_creations(&path);
        let live = live(owned.handle());
        let mut recovered = BTreeSet::new();
        for (family, name) in &live {
            let number: u64 = name
                .trim_start_matches('/')
                .trim_end_matches(".sst")
                .parse()
                .unwrap();
            if old_events.contains_key(&number) {
                continue;
            }
            let event = &events[&number];
            let codecs = field(event, "compression").unwrap();
            assert!([LZ4_FILE, RAW_FILE].contains(&codecs), "{family}: {codecs}");
            // The previous settings keep no filter anywhere, so a full one shows the new ones.
            let (entries, filter) = entries_and_filter(event);
            if SCANNED.contains(&family.as_str()) {
                assert_eq!(filter, 0, "{family}");
            } else if entries >= 1_000 {
                assert_eq!(filter, full_filter(entries), "{family}");
            } else {
                assert!(filter > 0, "{family}");
            }
            recovered.insert(family.as_str());
        }
        for family in ["nodes", "label_index"] {
            assert!(recovered.contains(family), "{family}: {recovered:?}");
        }
        owned.close().unwrap();
    }
}
