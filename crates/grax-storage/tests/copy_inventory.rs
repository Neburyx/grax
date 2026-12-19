//! A store taken through the stages that make the engine's files copies whole at each one, and
//! the copy opens as the same database and is destroyed by the engine's own destruction. Platforms
//! with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod tree_snapshot;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use grax_storage::{copy_database, destroy_database, Database, MaintenanceOutcome};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox};

/// What a store directory holds, by name: its kind, length and bytes, but not its identity.
fn contents(store: &Path) -> BTreeMap<PathBuf, (String, u64, Option<Vec<u8>>)> {
    let keep = |name: &PathBuf| name != Path::new(".");
    let mut tree = snapshot(store);
    tree.retain(|name, _| keep(name));
    let entry = |(name, entry): (PathBuf, tree_snapshot::Entry)| {
        (name, (entry.kind, entry.length, entry.bytes))
    };
    tree.into_iter().map(entry).collect()
}

#[test]
fn a_store_copies_whole_at_every_stage_of_its_life() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-inventory").unwrap());
    let root = authority.path().unwrap();
    let mut sandbox = Sandbox::new(authority);
    std::fs::create_dir(&root).unwrap();
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);

    let mut id = None;
    for stage in ["created and written", "reopened", "maintained"] {
        {
            let mut database = match id {
                None => Database::create(&source).unwrap(),
                Some(_) => Database::open(&source).unwrap(),
            };
            database.create_node(vec![], Default::default()).unwrap();
            id = Some(database.database_id());
            if stage == "maintained" {
                let quiet = (0..3).any(|_| {
                    database.maintain().unwrap() == MaintenanceOutcome::AlreadyAtFixedPoint
                });
                assert!(quiet, "no fixed point within three calls");
            }
        }
        await_quiet(&source);

        let before = snapshot(&source);
        copy_database(&source, &destination).unwrap();

        assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);

        assert_eq!(contents(&destination), contents(&source), "{stage}");
        assert_eq!(names(&root), ["copy", "source"], "{stage}");
        let copy = Database::open(&destination).unwrap();
        assert_eq!(Some(copy.database_id()), id, "{stage}");
        drop(copy);
        // The engine's own destruction removes the whole copy, and only it.
        destroy_database(&destination).unwrap();
        assert_eq!(names(&root), ["source"], "{stage}");
    }

    // Every kind of file the engine makes in the course of a life is among those copied.
    let held: Vec<String> = contents(&source)
        .into_keys()
        .map(|name| name.to_string_lossy().into_owned())
        .collect();
    let some = |keep: fn(&str) -> bool| held.iter().any(|name| keep(name));
    assert!(some(|name| name.starts_with("OPTIONS-")), "{held:?}");
    assert!(some(|name| name.starts_with("LOG.old.")), "{held:?}");
    assert!(some(|name| name.ends_with(".log")), "{held:?}");
    assert!(some(|name| name.ends_with(".sst")), "{held:?}");
    sandbox.finish().unwrap();
}

fn names(directory: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}
