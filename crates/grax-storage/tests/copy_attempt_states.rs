//! What a copy attempt leaves behind. A store attempt is a private directory that holds only its
//! engine lock and no seal, it is published as it is, and a failed attempt removes only what it
//! made. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod tree_snapshot;

use std::ffi::OsString;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use grax_storage::{
    copy_database_probed, destroy_database, AttemptStep, CopyProbe, Database, StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox};

/// A private root that the sandbox removes recursively, by unlinking and never through the engine,
/// holding a closed store named `source`; every endpoint and any staging entry sits inside it.
fn closed_store(tag: &str) -> (PathBuf, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let root = authority.path().unwrap();
    let sandbox = Sandbox::new(authority);
    std::fs::create_dir(&root).unwrap();
    drop(Database::create(root.join("source")).unwrap());
    await_quiet(&root.join("source"));
    (root, sandbox)
}

fn names(directory: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn a_store_attempt_is_published_holding_only_its_lock() {
    let (root, mut sandbox) = closed_store("attempt-published");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    let before = snapshot(&source);

    let probe = CopyProbe {
        state_only: true,
        ..CopyProbe::default()
    };
    copy_database_probed(&source, &destination, probe).unwrap();

    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    assert_eq!(names(&destination), ["LOCK"]);
    let lock = std::fs::symlink_metadata(destination.join("LOCK")).unwrap();
    assert!(lock.is_file() && lock.len() == 0 && lock.nlink() == 1);
    assert_eq!(destination.metadata().unwrap().mode() & 0o777, 0o700);
    assert_eq!(names(&root), ["copy", "source"]);
    sandbox.finish().unwrap();
}

/// A destination, spelt as `spelling`, that an independent actor creates during the copy is kept
/// and the attempt removed: the no-replace rename is what fails, with nothing appended. The copy is
/// the public one, through the lifecycle and with its files.
fn keeps_an_independent_destination(tag: &str, spelling: impl FnOnce(&Path) -> PathBuf) {
    let (root, mut sandbox) = closed_store(tag);
    let (source, destination) = (root.join("source"), root.join("copy"));
    let spelt = spelling(&root);
    sandbox.record(&destination);
    let before = snapshot(&source);
    let planted = destination.clone();
    let probe = CopyProbe {
        after_source_locked: Some(Box::new(move |_| {
            std::fs::create_dir(&planted)
                .and_then(|()| std::fs::write(planted.join("theirs"), b"theirs"))
                .map_err(|error| StorageError::Io(error.to_string()))
        })),
        ..CopyProbe::default()
    };

    let error = copy_database_probed(&source, &spelt, probe).unwrap_err();

    // Publication was attempted and refused by the no-replace rename. The whole text is checked,
    // so an appended cleanup error would fail it too.
    let refusal = StorageError::Io(rustix::io::Errno::EXIST.to_string());
    let expected = format!("copy publication to {} failed: {refusal}", spelt.display());
    assert!(
        matches!(&error, StorageError::Io(text) if *text == expected),
        "{error:?}"
    );
    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    assert_eq!(names(&destination), ["theirs"]);
    assert_eq!(
        std::fs::read(destination.join("theirs")).unwrap(),
        b"theirs"
    );
    assert_eq!(names(&root), ["copy", "source"]);
    sandbox.finish().unwrap();
}

#[test]
fn a_destination_that_appears_during_the_copy_is_kept_and_the_attempt_removed() {
    keeps_an_independent_destination("attempt-destination-appears", |root| root.join("copy"));
}

#[test]
fn a_relative_destination_is_kept_and_the_attempt_removed_the_same_way() {
    keeps_an_independent_destination("attempt-destination-relative", |root| {
        let depth = std::env::current_dir().unwrap().components().count() - 1;
        let up: PathBuf = std::iter::repeat_n("..", depth).collect();
        up.join(root.strip_prefix("/").unwrap()).join("copy")
    });
}

#[test]
fn the_staging_path_is_refused_to_every_other_operation_while_the_attempt_holds_it() {
    let (root, mut sandbox) = closed_store("attempt-staging-contender");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    let mut held = None;
    let probe = CopyProbe {
        state_only: true,
        after_attempt_created: Some(Box::new(|staging| {
            let lock = std::fs::symlink_metadata(staging.join("LOCK")).unwrap();
            held = Some((lock.dev(), lock.ino(), lock.len()));
            assert!(matches!(
                Database::open(staging),
                Err(StorageError::DatabaseBusy { .. })
            ));
            assert!(matches!(
                Database::create(staging),
                Err(StorageError::DatabaseBusy { .. })
            ));
            assert!(matches!(
                destroy_database(staging),
                Err(StorageError::DatabaseBusy { .. })
            ));
            assert_eq!(names(staging), ["LOCK"]);
            let lock = std::fs::symlink_metadata(staging.join("LOCK")).unwrap();
            assert_eq!(held, Some((lock.dev(), lock.ino(), lock.len())));
        })),
        ..CopyProbe::default()
    };

    copy_database_probed(&source, &destination, probe).unwrap();

    let lock = std::fs::symlink_metadata(destination.join("LOCK")).unwrap();
    assert_eq!(held, Some((lock.dev(), lock.ino(), 0)));
    assert_eq!(names(&destination), ["LOCK"]);
    assert_eq!(names(&root), ["copy", "source"]);
    sandbox.finish().unwrap();
}

#[test]
fn an_attempt_that_fails_at_allocation_or_pin_leaves_exactly_what_it_made() {
    let (root, mut sandbox) = closed_store("attempt-steps");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    let before = snapshot(&source);
    let fail_at = |step| CopyProbe {
        state_only: true,
        fail_at: Some(step),
        ..CopyProbe::default()
    };

    let error = copy_database_probed(&source, &destination, fail_at(AttemptStep::Allocate));
    assert!(matches!(error, Err(StorageError::Io(text)) if text == "injected failure at Allocate"));
    assert_eq!(names(&root), ["source"]);

    let error = copy_database_probed(&source, &destination, fail_at(AttemptStep::Pin));
    let Err(StorageError::Io(text)) = error else {
        panic!("a pin failure must fail the copy");
    };
    let kept = names(&root).remove(0);
    let kept_path = root.join(&kept);
    assert!(kept.to_string_lossy().starts_with(".grax-copy-dir-"));
    assert_eq!(
        text,
        format!(
            "io error: injected failure at Pin; retaining unverified private directory attempt {}",
            kept_path.display()
        )
    );
    assert!(names(&kept_path).is_empty());
    // No claim is outstanding on the kept directory: destroying it is refused as not a store,
    // not as busy, and it is left as it was.
    let refused = destroy_database(&kept_path);
    assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
    assert!(names(&kept_path).is_empty());
    assert_eq!(names(&root).len(), 2);
    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    sandbox.finish().unwrap();
}

#[test]
fn a_source_lock_replaced_before_the_rename_is_refused_before_anything_is_published() {
    let (root, mut sandbox) = closed_store("attempt-recheck");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    // After the attempt exists and before it is published, the source's lock is swapped and an
    // independent destination appears: only a check before the rename can fail with the lock's
    // diagnostic, since the rename itself would be refused and say so.
    let swap = |_: &Path| {
        std::fs::rename(source.join("LOCK"), source.join("LOCK.held")).unwrap();
        std::fs::File::create_new(source.join("LOCK")).unwrap();
        std::fs::create_dir(&destination).unwrap();
    };
    let probe = CopyProbe {
        state_only: true,
        after_attempt_created: Some(Box::new(swap)),
        ..CopyProbe::default()
    };

    let error = copy_database_probed(&source, &destination, probe);

    assert!(matches!(error, Err(StorageError::Io(text)) if text.contains("LOCK changed")));
    assert_eq!(names(&root), ["copy", "source"]);
    assert!(names(&destination).is_empty());
    std::fs::remove_file(source.join("LOCK")).unwrap();
    std::fs::rename(source.join("LOCK.held"), source.join("LOCK")).unwrap();
    sandbox.finish().unwrap();
}

#[test]
fn a_source_lock_replaced_after_publication_rolls_the_copy_back() {
    let (root, mut sandbox) = closed_store("attempt-rollback");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    let before = snapshot(&source);
    // The destination is published and its parent flushed; the source's lock is swapped before
    // the last check of the source.
    let swap = |published: &Path| {
        assert_eq!(names(published), ["LOCK"]);
        let lock = std::fs::symlink_metadata(published.join("LOCK")).unwrap();
        assert!(lock.is_file() && lock.len() == 0 && lock.nlink() == 1);
        std::fs::rename(source.join("LOCK"), source.join("LOCK.held")).unwrap();
        std::fs::File::create_new(source.join("LOCK")).unwrap();
    };
    let probe = CopyProbe {
        state_only: true,
        after_published: Some(Box::new(swap)),
        ..CopyProbe::default()
    };

    let error = copy_database_probed(&source, &destination, probe);

    let Err(StorageError::Io(text)) = error else {
        panic!("a source changed after publication must fail the copy");
    };
    assert!(
        text.contains("LOCK changed") && !text.contains("also failed"),
        "{text}"
    );
    assert_eq!(names(&root), ["source"]);
    std::fs::remove_file(source.join("LOCK")).unwrap();
    std::fs::rename(source.join("LOCK.held"), source.join("LOCK")).unwrap();
    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    sandbox.finish().unwrap();
}
