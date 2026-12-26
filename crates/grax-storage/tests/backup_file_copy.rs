//! A finished backup copied file by file, as an ordinary file tool copies it: a whole copy holds
//! what the backup holds, and a copy with a file missing or cut short is refused or holds it too.
//! Platforms with anchored copy only, as a backup is.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use backup_support::{identity, names, OwnedRows, Workspace};
use grax_core::{DatabaseId, PropKeyId, RelTypeId, Value};
use grax_storage::{Database, StorageError};

/// What a store holds, read in full.
#[derive(Debug, PartialEq)]
struct Held {
    id: DatabaseId,
    commit_seq: u64,
    rows: OwnedRows,
}

fn held(database: &Database) -> Result<Held, StorageError> {
    Ok(Held {
        id: database.database_id(),
        commit_seq: database.commit_seq()?,
        rows: database.store_rows_for_test()?,
    })
}

fn props(text: String) -> BTreeMap<PropKeyId, Value> {
    BTreeMap::from([(PropKeyId(1), Value::Str(text))])
}

/// Nodes and relationships, enough for several blocks of a table file.
fn fill(database: &Database, tag: &str) {
    let mut last = None;
    for row in 0..200 {
        let node = database
            .create_node(vec![], props(format!("{tag}-{row}-{}", "x".repeat(64))))
            .unwrap();
        if let Some(last) = last {
            database
                .create_edge(last, node, RelTypeId(0), props(tag.to_owned()))
                .unwrap();
        }
        last = Some(node);
    }
}

/// A backup of a store with rows in more than one table file, rows written after the last flush
/// and an index, and what it holds. The source is closed again.
fn backed_up(work: &Workspace) -> (PathBuf, Held) {
    let (source, backup) = (work.path("source"), work.path("backup"));
    let database = Database::create(&source).unwrap();
    fill(&database, "first");
    database.flush_for_test().unwrap();
    database.create_index_named("Person", "name").unwrap();
    fill(&database, "second");
    database.flush_for_test().unwrap();
    fill(&database, "unflushed");
    let report = database.backup(&backup).unwrap();
    let expected = held(&database).unwrap();
    assert_eq!(expected.commit_seq, report.commit_seq);
    assert_eq!(expected.id, report.database_id);
    (backup, expected)
}

/// The files of `directory` with their bytes.
fn contents(directory: &Path) -> Vec<(String, Vec<u8>)> {
    names(directory)
        .into_iter()
        .map(|name| {
            let bytes = std::fs::read(directory.join(&name)).unwrap();
            (name, bytes)
        })
        .collect()
}

/// A new directory `to` holding every file of `from`, each read and written as bytes, so that the
/// two share nothing.
fn copy_files(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for (name, bytes) in contents(from) {
        std::fs::write(to.join(name), bytes).unwrap();
    }
}

#[derive(Debug, PartialEq)]
enum Opened {
    Refused,
    Same,
    Different,
    ReadFailed,
}

fn open(copy: &Path, expected: &Held) -> Opened {
    let Ok(database) = Database::open(copy) else {
        return Opened::Refused;
    };
    match held(&database) {
        Ok(found) if found == *expected => Opened::Same,
        Ok(_) => Opened::Different,
        Err(_) => Opened::ReadFailed,
    }
}

/// The files of a backup, which hold at least one of each kind the tests rely on.
fn files(backup: &Path) -> Vec<(String, Vec<u8>)> {
    let files = contents(backup);
    let count = |of: fn(&str) -> bool| files.iter().filter(|(name, _)| of(name)).count();
    assert!(count(|name| name.ends_with(".sst")) > 1);
    assert!(count(|name| name.ends_with(".log")) > 0);
    assert!(count(|name| name.starts_with("MANIFEST-")) > 0);
    assert!(count(|name| name.starts_with("OPTIONS-")) > 0);
    assert!(count(|name| name == "CURRENT" || name == "LOCK") == 2);
    files
}

/// Open a fresh copy of `backup` in which `name` was changed by `damage`.
fn open_damaged(
    work: &Workspace,
    name: &str,
    expected: &Held,
    damage: impl FnOnce(&Path),
) -> Opened {
    let copy = work.path("damaged");
    copy_files(&work.path("backup"), &copy);
    damage(&copy.join(name));
    let opened = open(&copy, expected);
    std::fs::remove_dir_all(&copy).unwrap();
    opened
}

#[test]
fn a_whole_copy_holds_what_the_backup_holds_without_it_and_its_source() {
    let work = Workspace::new("backup-file-copy-whole");
    let (backup, expected) = backed_up(&work);
    let before = contents(&backup);
    let (copy, further) = (work.path("copy"), work.path("further"));
    copy_files(&backup, &copy);
    for name in names(&copy) {
        assert_ne!(
            identity(&copy.join(&name)),
            identity(&backup.join(&name)),
            "{name}"
        );
    }

    let database = Database::open(&copy).unwrap();
    assert_eq!(held(&database).unwrap(), expected);
    fill(&database, "after");
    database.flush_for_test().unwrap();
    let written = held(&database).unwrap();
    assert_ne!(written, expected);
    drop(database);
    assert_eq!(held(&Database::open(&copy).unwrap()).unwrap(), written);

    // Opening and writing the copy touched nothing of the backup.
    assert_eq!(contents(&backup), before);

    copy_files(&backup, &further);
    for gone in [&backup, &copy, &work.path("source")] {
        std::fs::remove_dir_all(gone).unwrap();
    }
    assert_eq!(open(&further, &expected), Opened::Same);
}

#[test]
fn a_copy_with_a_file_missing_or_cut_short_is_refused_or_holds_the_same() {
    let work = Workspace::new("backup-file-copy-cut");
    let (backup, expected) = backed_up(&work);
    for (name, bytes) in files(&backup) {
        // The engine opens without the lock file, which it makes again, and without the options
        // file. A log of the backup holds no rows, as the checkpoint flushes them under the write
        // lane, so an empty one loses none.
        let unneeded = name == "LOCK" || name.starts_with("OPTIONS-");
        let want = |emptied: bool| {
            if unneeded || (emptied && name.ends_with(".log")) {
                Opened::Same
            } else {
                Opened::Refused
            }
        };
        let missing = open_damaged(&work, &name, &expected, |file| {
            std::fs::remove_file(file).unwrap();
        });
        assert_eq!(missing, want(false), "{name} missing");
        let length = bytes.len();
        for keep in [length.saturating_sub(1), length / 2, 0] {
            if length == 0 {
                continue;
            }
            let cut = open_damaged(&work, &name, &expected, |file| {
                std::fs::write(file, &bytes[..keep]).unwrap();
            });
            assert_eq!(cut, want(keep == 0), "{name} cut to {keep} of {length}");
        }
    }
}

/// The limit of opening a copy: it does not read every block.
#[test]
fn damage_which_keeps_a_length_may_be_found_only_when_read_and_is_never_read_as_content() {
    let work = Workspace::new("backup-file-copy-changed");
    let (backup, expected) = backed_up(&work);
    let mut found_by_reading = 0;
    for (name, bytes) in files(&backup) {
        let length = bytes.len();
        if length == 0 {
            continue;
        }
        for at in [length / 4, length / 2, length.saturating_sub(20)] {
            let changed = open_damaged(&work, &name, &expected, |file| {
                let mut damaged = bytes.clone();
                damaged[at] ^= 0xff;
                std::fs::write(file, damaged).unwrap();
            });
            assert_ne!(changed, Opened::Different, "{name} changed at {at}");
            found_by_reading += u32::from(changed == Opened::ReadFailed);
        }
    }
    assert!(found_by_reading > 0);
}
