//! A closed store whose committed data is only in its write-ahead log copies to a new path that
//! shares no file with it, opens with the same identity and rows, and is destroyed completely,
//! while the source stays as it was. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod tree_snapshot;

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use grax_core::{PropKeyId, RelTypeId, Value};
use grax_storage::{copy_database, destroy_database, Database};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox};

/// The committed rows as the store reports them, one text per node and edge.
fn rows(database: &Database, nodes: &[grax_core::NodeId], edge: grax_core::EdgeId) -> Vec<String> {
    let mut rows: Vec<String> = nodes
        .iter()
        .map(|id| format!("{:?}", database.node(*id).unwrap().expect("node")))
        .collect();
    rows.push(format!("{:?}", database.edge(edge).unwrap().expect("edge")));
    rows.push(format!(
        "{} {}",
        database.node_count().unwrap(),
        database.edge_count().unwrap()
    ));
    rows
}

/// The names in `directory`, sorted.
fn names(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn a_store_whose_data_is_only_in_its_log_copies_opens_and_is_destroyed() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-wal-only").unwrap());
    let root = authority.path().unwrap();
    let mut sandbox = Sandbox::new(authority);
    std::fs::create_dir(&root).unwrap();
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);

    // The identity and the rows, taken from the original live handle.
    let (id, ids, edge, expected) = {
        let database = Database::create(&source).unwrap();
        let props = |text: &str| BTreeMap::from([(PropKeyId(1), Value::Str(text.to_owned()))]);
        let first = database.create_node(vec![], props("first")).unwrap();
        let second = database.create_node(vec![], props("second")).unwrap();
        let edge = database
            .create_edge(first, second, RelTypeId(0), props("edge"))
            .unwrap();
        let ids = [first, second];
        (
            database.database_id(),
            ids,
            edge,
            rows(&database, &ids, edge),
        )
    };
    await_quiet(&source);

    // The data is in the log alone: a nonempty log and no sorted-table file.
    let held = names(&source);
    assert!(held.iter().any(|name| name.ends_with(".log")), "{held:?}");
    assert!(!held.iter().any(|name| name.ends_with(".sst")), "{held:?}");
    let before = snapshot(&source);
    let log_length = |tree: &tree_snapshot::Snapshot| {
        tree.iter()
            .filter(|(name, _)| name.to_string_lossy().ends_with(".log"))
            .map(|(_, entry)| entry.length)
            .sum::<u64>()
    };
    assert!(log_length(&before) > 0, "{held:?}");

    copy_database(&source, &destination).unwrap();

    // What the copy holds, before it is opened: the same names; every entry a regular file of the
    // source's length, with a link count of one and an identity found nowhere in the source; the
    // source's bytes in every file but the lock file, which is empty and its own.
    assert_eq!(names(&destination), held);
    let source_inodes: BTreeSet<(u64, u64)> = before
        .values()
        .map(|entry| (entry.device, entry.inode))
        .collect();
    let copy = snapshot(&destination);
    for (name, entry) in &copy {
        assert!(
            !source_inodes.contains(&(entry.device, entry.inode)),
            "{}",
            name.display()
        );
        if name.as_path() == Path::new(".") {
            continue;
        }
        let status = std::fs::symlink_metadata(destination.join(name)).unwrap();
        assert!(
            status.is_file() && status.nlink() == 1,
            "{}",
            name.display()
        );
        assert_eq!(status.len(), before[name].length, "{}", name.display());
        if name.as_path() != Path::new("LOCK") {
            assert_eq!(entry.bytes, before[name].bytes, "{}", name.display());
        }
    }
    let lock = std::fs::symlink_metadata(destination.join("LOCK")).unwrap();
    assert!(lock.is_file() && lock.len() == 0);
    assert_eq!(log_length(&copy), log_length(&before));

    {
        let database = Database::open(&destination).unwrap();
        assert_eq!(database.database_id(), id);
        assert_eq!(rows(&database, &ids, edge), expected);
    }
    destroy_database(&destination).unwrap();
    assert_eq!(names(&root), ["source"]);

    // The source is exactly as it was, and opens as it did.
    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    let database = Database::open(&source).unwrap();
    assert_eq!(database.database_id(), id);
    assert_eq!(rows(&database, &ids, edge), expected);
    drop(database);
    sandbox.finish().unwrap();
}
