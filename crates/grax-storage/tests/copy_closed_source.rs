//! A copy is refused unless the source is a closed store: its engine lock is held by no one else
//! and its lock file is a single-link, empty, regular file. A refusal creates nothing and leaves
//! the source, and any other store's lock, as it was. The directory may hold only files the engine
//! owns, and the engine must list exactly the Grax column families. Platforms with anchored copy
//! only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod contender;
mod holder;
mod tree_snapshot;

use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use contender::{run_contender, run_open_contender, Outcome};
use grax_storage::{
    copy_database, copy_database_probed, database_physical_bytes, CopyProbe, Database, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use holder::Holder;
use tree_snapshot::{assert_same, await_quiet, observe, snapshot, Observation, Sandbox, Snapshot};

const HOLD_ENTRY: &str = "hold_db_child_entrypoint";
const CONTENDER_ENTRY: &str = "contender_child_entrypoint";
const READY: Duration = Duration::from_secs(10);
const RELEASE: Duration = Duration::from_secs(15);
/// What a copy says of a source that is a file or a pipe.
const NOT_A_DIRECTORY: &str = "copy source is not a directory database";

#[test]
fn hold_db_child_entrypoint() {
    holder::child_body();
}

#[test]
fn contender_child_entrypoint() {
    contender::child_body();
}

/// What a copy carries, by name: kind, length and bytes of every entry but the directory itself and
/// the lock file, which each store makes for itself. Nothing is followed or read through a link,
/// and an empty file is not read.
fn carried(store: &Path) -> std::collections::BTreeMap<PathBuf, (String, u64, Option<Vec<u8>>)> {
    let mut tree = snapshot(store);
    tree.retain(|name, _| name != Path::new(".") && name != Path::new("LOCK"));
    let entry = |(name, entry): (PathBuf, tree_snapshot::Entry)| {
        (name, (entry.kind, entry.length, entry.bytes))
    };
    tree.into_iter().map(entry).collect()
}

/// An admitted source copies every entry it holds, byte for byte, beside a lock file of its own (a
/// regular, empty, single-link file, by status); the copy is then removed, so what follows sees no
/// destination.
fn copies(source: &Path, destination: &Path) {
    copy_database(source, destination).unwrap();
    assert_eq!(carried(destination), carried(source));
    let lock = std::fs::symlink_metadata(destination.join("LOCK")).unwrap();
    assert!(lock.is_file() && lock.len() == 0 && lock.nlink() == 1);
    std::fs::remove_dir_all(destination).unwrap();
}

fn refusal(source: &Path, destination: &Path) -> String {
    match copy_database(source, destination) {
        Err(StorageError::Io(text)) => text,
        other => panic!("expected an I/O refusal, got {other:?}"),
    }
}

/// A closed store and the guard that removes it by unlinking, never through the engine: the guard
/// exists before the store is created, so a test that fails with a lock file replaced by an alias of
/// another store's lock cannot reach native destruction.
fn closed_store(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    drop(OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap());
    (authority, sandbox)
}

/// The names beside the store, where a staging directory would appear.
fn inventory(store: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(store.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

/// A store's tree without its information logs, which a failed open by another process may rotate.
fn data_files(store: &Path) -> Snapshot {
    let mut tree = snapshot(store);
    // Rotated logs change the directory's own length; its identity and mode are kept.
    if let Some(root) = tree.get_mut(Path::new(".")) {
        root.length = 0;
    }
    tree.retain(|name, _| {
        let file = name
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        file != "LOG" && !file.starts_with("LOG.old.")
    });
    tree
}

/// What a lock path is, from metadata alone: identity, link count and length.
fn shape(path: &Path) -> Option<(u64, u64, u64, u64)> {
    match std::fs::symlink_metadata(path) {
        Ok(m) => Some((m.dev(), m.ino(), m.nlink(), m.len())),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("{}: {error}", path.display()),
    }
}

/// Removes whatever is at `lock` without following it.
fn clear(lock: &Path) {
    match std::fs::symlink_metadata(lock) {
        Ok(m) if m.is_dir() => std::fs::remove_dir(lock).unwrap(),
        Ok(_) => std::fs::remove_file(lock).unwrap(),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => panic!("{}: {error}", lock.display()),
    }
}

/// A plain empty lock file, created exclusively where nothing is left.
fn plain_lock(lock: &Path) {
    clear(lock);
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(lock)
        .unwrap();
}

/// Makes the lock file of the named shape and says what a refusal must name.
fn malform(shape: &str, lock: &Path, alias: &Path) -> &'static str {
    clear(lock);
    match shape {
        "absent" => "is missing",
        "bytes" => {
            std::fs::write(lock, b"x").unwrap();
            "is not empty"
        }
        "linked" => {
            plain_lock(lock);
            std::fs::hard_link(lock, alias).unwrap();
            "has other links"
        }
        _ => {
            match shape {
                "directory" => std::fs::create_dir(lock).unwrap(),
                "symlink" => symlink("IDENTITY", lock).unwrap(),
                _ => assert!(Command::new("mkfifo").arg(lock).status().unwrap().success()),
            }
            "is not a regular file"
        }
    }
}

#[test]
fn a_store_held_by_another_process_is_refused_and_nothing_is_created() {
    let (authority, sandbox) = closed_store("copy-held");
    let path = authority.path().unwrap();
    let canonical = std::fs::canonicalize(&path).unwrap();
    let destination = path.with_extension("copy");
    let mut holder = Holder::start(sandbox, authority, HOLD_ENTRY, true);
    holder.record(&destination);
    holder.await_ready(READY);
    await_quiet(&path);

    let (before, names) = (snapshot(&path), inventory(&path));
    let error = copy_database(&path, &destination).unwrap_err();
    holder.assert_alive();
    assert!(
        matches!(&error, StorageError::DatabaseBusy { path } if *path == canonical),
        "{error:?}"
    );
    assert!(!destination.exists());
    assert_eq!(inventory(&path), names);
    // The refused attempt may rotate `LOG` through the incumbent; nothing else may change.
    assert!(matches!(
        observe(&before, &snapshot(&path)),
        Observation::Exact | Observation::LogAppended { .. }
    ));

    holder.release_and_reap(RELEASE);
    copies(&path, &destination);
    holder.finish().unwrap();
}

/// Typed refusals with the store left as it was, for each way a lock file can be malformed. That
/// the shared lock inode is never opened is shown by the next test, not here.
#[test]
fn a_lock_file_that_is_not_a_single_empty_regular_file_is_refused_untouched() {
    let (authority, mut sandbox) = closed_store("copy-lock-shapes");
    let store = authority.path().unwrap();
    let destination = store.with_extension("copy");
    let alias = store.with_extension("alias");
    let lock = store.join("LOCK");
    sandbox.record(&destination);
    sandbox.record(&alias);
    copies(&store, &destination);

    for name in ["absent", "directory", "symlink", "fifo", "bytes", "linked"] {
        let reason = malform(name, &lock, &alias);
        let (before, names, lock_before) = (snapshot(&store), inventory(&store), shape(&lock));
        let text = refusal(&store, &destination);
        assert!(
            text.contains("not a closed store") && text.contains(reason),
            "{name}: {text}"
        );
        assert!(!destination.exists(), "{name}");
        assert_eq!(
            inventory(&store),
            names,
            "{name}: no staging entry may appear"
        );
        assert_eq!(shape(&lock), lock_before, "{name}");
        assert_same(&before, &snapshot(&store), name);
        if name == "linked" {
            assert_eq!(shape(&alias), lock_before, "{name}");
            std::fs::remove_file(&alias).unwrap();
        }
        plain_lock(&lock);
    }
    copies(&store, &destination);
    sandbox.finish().unwrap();
}

#[test]
fn a_source_lock_linked_to_an_incumbent_store_is_refused_and_the_incumbent_stays_locked() {
    let incumbent_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-incumbent").unwrap());
    let incumbent =
        OwnedTemporaryDatabase::create(&incumbent_authority, |path| Database::create(path))
            .unwrap();
    let incumbent_path = incumbent_authority.path().unwrap();
    let held = incumbent_path.join("LOCK");
    // The source's guard is installed before its lock file is touched and removes by unlinking.
    let (source_authority, mut sandbox) = closed_store("copy-linked-source");
    let source = source_authority.path().unwrap();
    let destination = source.with_extension("copy");
    let lock = source.join("LOCK");
    sandbox.record(&destination);
    assert_eq!(
        run_open_contender(&incumbent_authority, CONTENDER_ENTRY),
        Outcome::Busy
    );
    await_quiet(&incumbent_path);

    std::fs::remove_file(&lock).unwrap();
    std::fs::hard_link(&held, &lock).unwrap();
    // The shared inode is empty and has two links, so the snapshots below cannot open it.
    let linked = shape(&held);
    assert!(matches!(linked, Some((_, _, 2, 0))), "{linked:?}");
    let (source_before, names) = (snapshot(&source), inventory(&source));
    let data_before = data_files(&incumbent_path);
    let text = refusal(&source, &destination);
    assert!(text.contains("has other links"), "{text}");
    assert!(!destination.exists());
    assert_eq!(inventory(&source), names);
    assert_eq!((shape(&held), shape(&lock)), (linked, linked));
    assert_same(&source_before, &snapshot(&source), "source");
    assert_same(&data_before, &data_files(&incumbent_path), "incumbent data");
    // Opening and closing the shared lock inode here would have released the incumbent's lock.
    assert_eq!(
        run_open_contender(&incumbent_authority, CONTENDER_ENTRY),
        Outcome::Busy
    );

    // The released incumbent is an admitted source: the call returns having released its guard,
    // so an independent process can open it. The authority that honours the child's lease stays.
    drop(incumbent);
    std::fs::remove_file(&lock).unwrap();
    copies(&incumbent_path, &destination);
    assert_eq!(
        run_open_contender(&incumbent_authority, CONTENDER_ENTRY),
        Outcome::Opened
    );
    sandbox.finish().unwrap();
    incumbent_authority.checked_cleanup().unwrap();
}

fn probe<'a>(hook: impl FnMut(&Path) -> Result<(), StorageError> + 'a) -> CopyProbe<'a> {
    CopyProbe {
        after_source_locked: Some(Box::new(hook)),
        ..CopyProbe::default()
    }
}

/// While the copy holds its source, no other process can open or destroy it, and
/// measuring it from this process does not release the hold; when the call returns another process
/// is admitted. Failed attempts by the children may rotate `LOG`, so only data files are compared.
#[test]
fn a_copy_holds_its_source_against_other_processes_and_releases_it_on_return() {
    // Children run here, so cleanup goes through the authority that honours their leases and
    // the store is destroyed only after the copy has released it.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-hold").unwrap());
    drop(OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap());
    let path = authority.path().unwrap();
    // The destination is reserved on its own and removed by unlinking, whatever happens to the
    // source's authority.
    let destination_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("copy-hold-destination").unwrap(),
    );
    let mut destination_sandbox = Sandbox::new(destination_authority.clone());
    let destination = destination_authority.path().unwrap();
    let before = data_files(&path);
    let source_names = inventory(&path);

    let held = |source: &Path| {
        assert_eq!(
            run_open_contender(&authority, CONTENDER_ENTRY),
            Outcome::Busy
        );
        assert_eq!(
            run_contender(&authority, CONTENDER_ENTRY, true),
            Outcome::Busy
        );
        database_physical_bytes(source).unwrap();
        assert_eq!(database_physical_bytes(source.join("LOCK")).unwrap(), 0);
        assert_eq!(
            run_open_contender(&authority, CONTENDER_ENTRY),
            Outcome::Busy
        );
        Ok(())
    };
    copy_database_probed(&path, &destination, probe(held)).unwrap();
    assert_eq!(inventory(&path), source_names);
    assert_eq!(inventory(&destination), [destination.file_name().unwrap()]);
    assert_same(&before, &data_files(&path), "source data");
    assert_eq!(
        run_open_contender(&authority, CONTENDER_ENTRY),
        Outcome::Opened
    );
    authority.checked_cleanup().unwrap();
    destination_sandbox.finish().unwrap();
}

/// A lock replaced while the hold is in force is caught where revalidation next runs, with the
/// changed-lock diagnostic and not the unsupported one. Cleanup unlinks; nothing is destroyed.
#[test]
fn a_lock_replaced_while_the_copy_holds_it_is_refused_as_a_changed_lock() {
    let (authority, mut sandbox) = closed_store("copy-lock-replaced");
    let path = authority.path().unwrap();
    let destination = path.with_extension("copy");
    sandbox.record(&destination);

    let replace = |source: &Path| {
        std::fs::rename(source.join("LOCK"), source.join("LOCK.replaced")).unwrap();
        plain_lock(&source.join("LOCK"));
        Ok(())
    };
    let error = copy_database_probed(&path, &destination, probe(replace)).unwrap_err();
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("copy source LOCK changed while it was held")),
        "{error:?}"
    );
    assert!(!destination.exists());
    sandbox.finish().unwrap();
}

/// A refusal for `reason` that names `entry`.
fn assert_names(text: &str, entry: &Path, reason: &str) {
    assert!(text.contains(reason), "{text}");
    assert!(text.contains(&format!("{entry:?}")), "{text}");
}

/// Plants `kind` at `entry`, which must not exist; a symlink points at `target`.
fn plant(kind: &str, entry: &Path, target: &Path) {
    match kind {
        "file" => drop(std::fs::File::create_new(entry).unwrap()),
        "directory" => std::fs::create_dir(entry).unwrap(),
        "symlink" => symlink(target, entry).unwrap(),
        _ => {
            let made = Command::new("mkfifo").arg(entry).status().unwrap();
            assert!(made.success());
        }
    }
}

/// Everything in the store's private parent: the store, the destination and any staging entry.
fn around(store: &Path) -> Snapshot {
    snapshot(store.parent().unwrap())
}

#[test]
fn an_entry_the_engine_does_not_own_is_refused_by_name_and_nothing_changes() {
    let (authority, mut sandbox) = closed_store("copy-unowned");
    let store = authority.path().unwrap();
    let destination = store.with_extension("copy");
    let target = store.with_extension("target");
    sandbox.record(&destination);
    sandbox.record(&target);
    std::fs::write(&target, b"target").unwrap();

    for (name, kind, reason) in [
        ("notes.txt", "file", "not an engine file"),
        ("METADB-1", "directory", "subdirectory"),
        ("000009.sst", "directory", "subdirectory"),
        ("000009.log", "symlink", "symlink"),
        ("000011.log", "fifo", "not a regular file"),
    ] {
        let entry = store.join(name);
        plant(kind, &entry, &target);
        let before = around(&store);
        let text = refusal(&store, &destination);
        assert_names(&text, &entry, reason);
        assert_same(&before, &around(&store), name);
        clear(&entry);
    }
    copies(&store, &destination);
    sandbox.finish().unwrap();
}

/// Whether a source reached the lock is whether the probe's hook ran.
#[test]
fn a_source_that_is_not_a_store_is_refused_and_only_a_directory_reaches_the_lock() {
    let (authority, mut sandbox) = closed_store("copy-not-a-store");
    let parent = authority.path().unwrap().parent().unwrap().to_path_buf();
    let (source, destination) = (parent.join("source"), parent.join("destination"));
    sandbox.record(&source);
    sandbox.record(&destination);
    let attempt = |reason: &str, locked: bool| {
        let before = snapshot(&parent);
        let reached = std::cell::Cell::new(false);
        let hook = probe(|_| {
            reached.set(true);
            Ok(())
        });
        let error = copy_database_probed(&source, &destination, hook).unwrap_err();
        assert!(
            matches!(&error, StorageError::Io(text) if text.contains(reason)),
            "{error:?}"
        );
        assert_eq!(reached.get(), locked, "{error:?}");
        assert!(!destination.exists());
        assert_same(&before, &snapshot(&parent), reason);
    };

    for kind in ["file", "fifo"] {
        plant(kind, &source, &source);
        attempt(NOT_A_DIRECTORY, false);
        clear(&source);
    }
    std::fs::create_dir(&source).unwrap();
    attempt("not a closed store", false);
    std::fs::File::create_new(source.join("notes.txt")).unwrap();
    attempt("not a closed store", false);
    plain_lock(&source.join("LOCK"));
    attempt("not an engine file", true);
    clear(&source.join("notes.txt"));
    attempt("CURRENT is missing", true);
    sandbox.finish().unwrap();
}

/// `CURRENT` and its manifest are checked by status first, so a link to a valid copy is refused.
#[test]
fn current_and_its_manifest_must_be_nonempty_regular_files() {
    let (authority, mut sandbox) = closed_store("copy-manifest");
    let store = authority.path().unwrap();
    let destination = store.with_extension("copy");
    let target = store.with_extension("target");
    sandbox.record(&destination);
    sandbox.record(&target);
    let current = std::fs::read_to_string(store.join("CURRENT")).unwrap();
    let manifest = current.trim_end();

    for (name, how, reason) in [
        ("CURRENT", "symlink", "symlink"),
        (manifest, "symlink", "symlink"),
        ("CURRENT", "absent", "CURRENT is missing"),
        ("CURRENT", "empty", "CURRENT is empty"),
        ("CURRENT", "junk", "CURRENT does not name a manifest"),
        (manifest, "absent", "is missing"),
        (manifest, "empty", "is empty"),
        (manifest, "corrupt", "cannot read the store layout"),
    ] {
        let path = store.join(name);
        let bytes = std::fs::read(&path).unwrap();
        clear(&path);
        match how {
            "symlink" => {
                std::fs::write(&target, &bytes).unwrap();
                symlink(&target, &path).unwrap();
            }
            "empty" => std::fs::write(&path, b"").unwrap(),
            "junk" => std::fs::write(&path, b"junk\n").unwrap(),
            // One byte of the first record inverted, the length kept: a checksum mismatch.
            "corrupt" => {
                let mut copy = bytes.clone();
                copy[9] ^= 0xff;
                std::fs::write(&path, copy).unwrap();
            }
            _ => {}
        }
        let before = around(&store);
        let text = refusal(&store, &destination);
        assert!(text.contains(reason), "{name} {how}: {text}");
        assert_same(&before, &around(&store), name);
        clear(&path);
        std::fs::write(path, bytes).unwrap();
    }
    copies(&store, &destination);
    sandbox.finish().unwrap();
}

/// A complete family set is enough, whatever the metadata: such a directory is made natively.
#[test]
fn only_a_complete_family_set_is_admitted_whatever_the_metadata() {
    let (authority, mut sandbox) = closed_store("copy-families");
    let store = authority.path().unwrap();
    let destination = store.with_extension("copy");
    let (incomplete, default_only) = (store.with_extension("a"), store.with_extension("b"));
    for path in [&destination, &incomplete, &default_only] {
        sandbox.record(path);
    }
    let families = rocksdb::DB::list_cf(&rocksdb::Options::default(), &store).unwrap();
    let mut options = rocksdb::Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let names = || families.iter().map(String::as_str);
    drop(rocksdb::DB::open_cf(&options, &incomplete, names()).unwrap());
    drop(rocksdb::DB::open(&options, &default_only).unwrap());
    drop(rocksdb::DB::open_cf(&options, &store, names().chain(["extra"])).unwrap());

    copies(&incomplete, &destination);
    for source in [&default_only, &store] {
        let before = around(source);
        let text = refusal(source, &destination);
        assert!(text.contains("not exactly the Grax set"), "{text}");
        assert_same(&before, &around(source), "refused family set");
    }
    sandbox.finish().unwrap();
}

#[test]
fn engine_file_names_are_matched_whole_with_numbers_of_one_to_twenty_digits() {
    let (authority, mut sandbox) = closed_store("copy-grammar");
    let store = authority.path().unwrap();
    let destination = store.with_extension("copy");
    sandbox.record(&destination);
    let admitted = "000007.sst 9.ldb 000010.dbtmp 18446744073709551615.blob LOG.old \
        LOG.old.1734000000000000 OPTIONS-000099.dbtmp COMPACTION_PROGRESS-5 \
        COMPACTION_PROGRESS-5.dbtmp";
    let refused = "18446744073709551616.sst 000000000000000000001.sst .sst MANIFEST- LOG.old. \
        12a.sst 12.SST 12.sst.bak MANIFEST-1.dbtmp manifest-18446744073709551615 \u{661}.sst";
    for (names, admit) in [(admitted, true), (refused, false)] {
        for name in names.split_whitespace() {
            let entry = store.join(name);
            let mut file = std::fs::File::create_new(&entry).unwrap();
            std::io::Write::write_all(&mut file, name.as_bytes()).unwrap();
            let before = around(&store);
            match admit {
                true => copies(&store, &destination),
                false => assert_names(&refusal(&store, &destination), &entry, "not an engine file"),
            }
            assert_same(&before, &around(&store), name);
            std::fs::remove_file(&entry).unwrap();
        }
    }
    // Names that are not UTF-8 stay distinct in the message. A filesystem that refuses to create
    // them with the illegal-byte-sequence error (APFS) skips this, before either row exists, and
    // the formatter has its own library test. Any other creation error fails.
    let mut texts = Vec::new();
    for lead in [0xffu8, 0xfe] {
        let entry = store.join(std::ffi::OsStr::from_bytes(&[lead, b'.', b's']));
        match std::fs::File::create_new(&entry) {
            Ok(_) => {}
            Err(error)
                if texts.is_empty()
                    && error.raw_os_error() == Some(rustix::io::Errno::ILSEQ.raw_os_error()) =>
            {
                break
            }
            Err(error) => panic!("{}: {error}", entry.display()),
        }
        let before = around(&store);
        let text = refusal(&store, &destination);
        assert_names(&text, &entry, "not an engine file");
        assert_same(&before, &around(&store), "non-UTF-8 name");
        texts.push(text);
        std::fs::remove_file(&entry).unwrap();
    }
    assert!(texts.is_empty() || (texts.len() == 2 && texts[0] != texts[1]));
    sandbox.finish().unwrap();
}

#[test]
fn a_destination_inside_the_source_is_refused_in_any_spelling() {
    let (authority, mut sandbox) = closed_store("copy-descendant");
    let store = authority.path().unwrap();
    let inside = store.join("copy");
    let before = around(&store);
    // The same place reached by climbing out of the working directory and down again.
    let up = std::env::current_dir().unwrap().components().count() - 1;
    let relative: PathBuf = std::iter::repeat_n("..", up)
        .collect::<PathBuf>()
        .join(inside.strip_prefix("/").unwrap());
    let refused = |destination: &Path| {
        let text = refusal(&store, destination);
        assert!(text.contains("inside the source"), "{text}");
        assert!(!inside.exists());
    };
    for destination in [&inside, &relative] {
        refused(destination);
        assert_same(&before, &around(&store), "descendant destination");
    }
    // Held by a database in this process, the source is busy to a copy. The refusal still comes
    // first, which shows the check precedes the path locks.
    let held = Database::open(&store).unwrap();
    for destination in [&inside, &relative] {
        refused(destination);
    }
    drop(held);
    sandbox.finish().unwrap();
}
