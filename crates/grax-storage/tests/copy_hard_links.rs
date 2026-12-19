//! A copy makes fresh files and never opens an empty one, so a file name that is another store's
//! lock inode cannot release that store's lock. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod contender;
mod tree_snapshot;

use std::collections::BTreeMap;
use std::fs::Permissions;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc::channel;

use contender::{run_open_contender, Outcome};
use grax_storage::{copy_database_probed, CopyProbe, Database, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox};

const CONTENDER_ENTRY: &str = "contender_child_entrypoint";

#[test]
fn contender_child_entrypoint() {
    contender::child_body();
}

/// A closed store with a sandbox that removes it by unlinking, never through the engine.
fn closed_store(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    drop(OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap());
    (authority, sandbox)
}

/// A private root holding a closed store `source`, with `copy` and `link` recorded for removal
/// before anything creates them; staging directories land in the root too.
fn private_root(tag: &str) -> (PathBuf, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let root = authority.path().unwrap();
    let mut sandbox = Sandbox::new(authority);
    std::fs::create_dir(&root).unwrap();
    sandbox.record(&root.join("copy"));
    sandbox.record(&root.join("link"));
    drop(Database::create(root.join("source")).unwrap());
    await_quiet(&root.join("source"));
    (root, sandbox)
}

/// Every file of a store's directory by name: its metadata and bytes (none for an empty file). Information logs, which a
/// failed open by another process may rotate, are left out when `data_only`.
fn files(store: &Path, data_only: bool) -> BTreeMap<String, (std::fs::Metadata, Vec<u8>)> {
    std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap())
        .map(|entry| (entry.file_name().into_string().unwrap(), entry.path()))
        .filter(|(name, _)| !data_only || !name.starts_with("LOG"))
        .map(|(name, path)| {
            // An empty file is never opened here either: it may be a lock inode.
            let meta = std::fs::symlink_metadata(&path).unwrap();
            let bytes = match meta.is_file() && meta.len() > 0 {
                true => std::fs::read(&path).unwrap(),
                false => vec![],
            };
            (name, (meta, bytes))
        })
        .collect()
}

/// A store's data files as they are while another store's copy runs: identity, mode, links, length
/// and bytes.
fn data(store: &Path) -> BTreeMap<String, (u64, u32, u64, u64, Vec<u8>)> {
    let found = files(store, true);
    let key = |meta: std::fs::Metadata| (meta.ino(), meta.mode(), meta.nlink(), meta.len());
    found
        .into_iter()
        .map(|(name, (meta, bytes))| {
            let (ino, mode, links, len) = key(meta);
            (name, (ino, mode, links, len, bytes))
        })
        .collect()
}

fn names(directory: &Path) -> Vec<String> {
    files(directory, false).into_keys().collect()
}

/// The copy makes every file new, and never opens an empty source file: one that is another open
/// store's lock keeps that store's lock, which a child process shows after the copy.
#[test]
fn a_copy_gives_every_file_a_fresh_inode_and_never_opens_an_empty_one() {
    let (other_authority, mut other_box) = closed_store("links-other");
    let (root, mut sandbox) = private_root("links-source");
    let (source, destination, link) = (root.join("source"), root.join("copy"), root.join("link"));
    let other = other_authority.path().unwrap();
    // An empty `LOG` that is another store's lock, an empty log nobody can read, and a nonempty
    // file linked elsewhere.
    std::fs::remove_file(source.join("LOG")).unwrap();
    std::fs::hard_link(other.join("LOCK"), source.join("LOG")).unwrap();
    std::fs::write(source.join("000099.log"), b"").unwrap();
    std::fs::set_permissions(source.join("000099.log"), Permissions::from_mode(0o000)).unwrap();
    assert!(matches!(
        std::fs::File::open(source.join("000099.log")),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied
    ));
    std::fs::hard_link(source.join("CURRENT"), &link).unwrap();
    let (before, original) = (snapshot(&source), files(&source, false));

    let (live, ready) = channel();
    let mut asked = Vec::new();
    let mut live_files = None;
    std::thread::scope(|scope| {
        // Dropped by a panic below, which ends the helper's wait instead of hanging the scope.
        let (release, released) = channel::<()>();
        // The helper waits for this, and leaves when it is dropped without a send.
        let (start, started) = channel::<()>();
        let path = other.clone();
        let helper = scope.spawn(move || {
            if started.recv().is_err() {
                return;
            }
            let held = Database::open(&path).unwrap();
            live.send(()).unwrap();
            let _ = released.recv();
            drop(held);
        });
        let probe = CopyProbe {
            copy_files: true,
            before_entry: Some(Box::new(|path: &Path| {
                if path.ends_with("LOG") {
                    start.send(()).unwrap();
                    ready.recv().unwrap();
                    // The store is live and the name is still its empty lock inode.
                    let (lock, log) = (other.join("LOCK"), path.metadata().unwrap());
                    let lock = lock.metadata().unwrap();
                    assert_eq!((lock.ino(), lock.nlink(), lock.len()), (log.ino(), 2, 0));
                    live_files = Some(data(&other));
                }
                asked.push(path.file_name().unwrap().to_str().unwrap().to_owned());
                Ok(())
            })),
            ..CopyProbe::default()
        };
        copy_database_probed(&source, &destination, probe).unwrap();
        assert_eq!(
            run_open_contender(&other_authority, CONTENDER_ENTRY),
            Outcome::Busy
        );
        assert_eq!(live_files.unwrap(), data(&other));
        release.send(()).unwrap();
        helper.join().unwrap();
    });
    assert_eq!(
        run_open_contender(&other_authority, CONTENDER_ENTRY),
        Outcome::Opened
    );

    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    let after = files(&source, false);
    assert_eq!(after.len(), original.len());
    for (name, (meta, _)) in &after {
        assert_eq!(meta.nlink(), original[name].0.nlink(), "{name}");
    }
    let (linked, current) = (std::fs::metadata(&link).unwrap(), &after["CURRENT"]);
    assert_eq!((linked.ino(), linked.nlink()), (current.0.ino(), 2));
    assert_eq!(std::fs::read(&link).unwrap(), current.1);
    let copied = files(&destination, false);
    assert_eq!(
        copied.keys().collect::<Vec<_>>(),
        original.keys().collect::<Vec<_>>()
    );
    // The hook was asked about every file but `LOCK`, once each.
    asked.sort();
    let expected: Vec<_> = original.keys().filter(|name| *name != "LOCK").collect();
    assert_eq!(asked.iter().collect::<Vec<_>>(), expected);
    for (name, (made, bytes)) in &copied {
        assert!(made.is_file() && made.nlink() == 1, "{name}");
        assert_eq!(made.mode() & 0o777, 0o600, "{name}");
        assert!(
            original.values().all(|(from, _)| from.ino() != made.ino()),
            "{name}"
        );
        match name.as_str() {
            "LOG" | "000099.log" | "LOCK" => assert!(bytes.is_empty() && made.len() == 0, "{name}"),
            _ => assert_eq!(bytes, &original[name].1, "{name}"),
        }
    }
    sandbox.finish().unwrap();
    other_box.finish().unwrap();
}

/// A hook that refuses ends the copy before the file it was asked about is made, and the attempt
/// leaves nothing behind; with the entry independent and empty, a retry copies it.
#[test]
fn a_refusing_entry_hook_leaves_nothing_and_a_retry_with_an_independent_empty_log_copies() {
    let (root, mut sandbox) = private_root("links-refused");
    let (source, destination) = (root.join("source"), root.join("copy"));
    let before = snapshot(&source);
    let staged = std::cell::RefCell::new(PathBuf::new());

    let probe = CopyProbe {
        copy_files: true,
        after_attempt_created: Some(Box::new(|staging: &Path| {
            *staged.borrow_mut() = staging.to_path_buf();
        })),
        before_entry: Some(Box::new(|_: &Path| {
            // Only the attempt's own lock exists in the staging directory when it is asked.
            assert_eq!(names(&staged.borrow()), ["LOCK"]);
            Err(StorageError::Io("refused".to_owned()))
        })),
        ..CopyProbe::default()
    };
    let error = copy_database_probed(&source, &destination, probe).unwrap_err();

    assert!(
        matches!(&error, StorageError::Io(text) if text == "refused"),
        "{error:?}"
    );
    assert_eq!(names(&root), ["source"]);
    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);

    std::fs::remove_file(source.join("LOG")).unwrap();
    std::fs::write(source.join("LOG"), b"").unwrap();
    let probe = CopyProbe {
        copy_files: true,
        ..CopyProbe::default()
    };
    copy_database_probed(&source, &destination, probe).unwrap();
    let log = std::fs::symlink_metadata(destination.join("LOG")).unwrap();
    assert!(log.is_file() && log.len() == 0 && log.nlink() == 1);
    sandbox.finish().unwrap();
}

/// What a hook does to an entry is seen again before anything is opened: a link put in the place
/// of an empty file, or an empty file in the place of `CURRENT`, refuses the copy and leaves
/// nothing.
#[test]
fn an_entry_replaced_while_the_copy_is_paused_is_refused_before_it_is_opened() {
    let cases = [
        ("000099.log", true, "entry changed after it was checked"),
        ("CURRENT", false, "entry changed while the copy was paused"),
    ];
    for (entry, link, diagnostic) in cases {
        let (root, mut sandbox) = private_root("links-replaced");
        let (source, destination) = (root.join("source"), root.join("copy"));
        std::fs::write(source.join("000099.log"), b"").unwrap();
        let probe = CopyProbe {
            copy_files: true,
            before_entry: Some(Box::new(|path: &Path| {
                if path.ends_with(entry) {
                    std::fs::remove_file(path).unwrap();
                    match link {
                        true => std::os::unix::fs::symlink("elsewhere", path).unwrap(),
                        false => std::fs::write(path, b"").unwrap(),
                    }
                }
                Ok(())
            })),
            ..CopyProbe::default()
        };
        let error = copy_database_probed(&source, &destination, probe).unwrap_err();

        assert!(
            matches!(&error, StorageError::Io(text) if text.contains(diagnostic)),
            "{error:?}"
        );
        assert_eq!(names(&root), ["source"]);
        sandbox.finish().unwrap();
    }
}
