//! A copy that fails inside the payload leaves no destination and no staging, the source as it
//! was, and both locks released; a full device is its own typed error. Platforms with anchored
//! copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod contender;
mod tree_snapshot;

use std::cell::{Cell, RefCell};
use std::ffi::OsString;
use std::io::Error;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use contender::{run_open_contender, Outcome};
use grax_storage::{
    copy_database_probed, destroy_database, AttemptStep, CopyProbe, Database, PayloadStep,
    StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use rustix::fs::{open, Mode, OFlags};
use rustix::io::Errno;
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox, Snapshot};

const CONTENDER_ENTRY: &str = "contender_child_entrypoint";

#[test]
fn contender_child_entrypoint() {
    contender::child_body();
}

/// A closed source that a child process can be pointed at, and an empty private root that holds
/// the destination and any staging directory, each removed by unlinking.
struct Fixture {
    authority: TemporaryCleanupAuthority,
    source: PathBuf,
    destination: PathBuf,
    root: PathBuf,
    sandboxes: [Sandbox; 2],
}

fn fixture(tag: &str) -> Fixture {
    let reserve =
        |tag: &str| TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let authority = reserve(tag);
    let source_box = Sandbox::new(authority.clone());
    drop(OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap());
    await_quiet(&authority.path().unwrap());
    let root_authority = reserve(&format!("{tag}-root"));
    let root = root_authority.path().unwrap();
    let mut root_box = Sandbox::new(root_authority);
    std::fs::create_dir(&root).unwrap();
    root_box.record(&root.join("copy"));
    Fixture {
        source: authority.path().unwrap(),
        destination: root.join("copy"),
        authority,
        root,
        sandboxes: [source_box, root_box],
    }
}

/// A probe that copies for real and runs `hook` at each place in the payload.
fn probe<'a>(hook: impl FnMut(PayloadStep, &Path) -> std::io::Result<()> + 'a) -> CopyProbe<'a> {
    CopyProbe {
        copy_files: true,
        at_payload: Some(Box::new(hook)),
        ..CopyProbe::default()
    }
}

fn names(directory: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = std::fs::read_dir(directory).unwrap().collect();
    names.sort_by_key(|entry| entry.as_ref().unwrap().file_name());
    names.into_iter().map(|e| e.unwrap().file_name()).collect()
}

impl Fixture {
    fn fail(&self, probe: CopyProbe<'_>) -> StorageError {
        copy_database_probed(&self.source, &self.destination, probe).unwrap_err()
    }

    /// The source is as it was.
    fn assert_nothing_left(&self, before: &Snapshot) {
        assert_eq!(observe(before, &snapshot(&self.source)), Observation::Exact);
        self.assert_destination_free();
    }

    /// Nothing is left in the root, and the destination path is free.
    fn assert_destination_free(&self) {
        assert!(names(&self.root).is_empty());
        self.assert_destination_claim_free();
    }

    /// The destination can be created and destroyed here, beside anything else in the root.
    fn assert_destination_claim_free(&self) {
        drop(Database::create(&self.destination).unwrap());
        destroy_database(&self.destination).unwrap();
    }

    /// No lock is still held, and the sandboxes are removed with a check. A child opens the source
    /// (its engine lock is free), then this process does (a lock this process kept would still
    /// refuse it, and a child's close could not have hidden one). A successful open changes the
    /// source's files, so this follows every snapshot.
    fn finish(mut self) {
        let outcome = run_open_contender(&self.authority, CONTENDER_ENTRY);
        assert_eq!(outcome, Outcome::Opened);
        drop(Database::open(&self.source).unwrap());
        self.sandboxes.iter_mut().for_each(|b| b.finish().unwrap());
    }
}

/// A failure at each place in the payload, and a full device at each, ends the copy with nothing
/// left; the full device is typed and the rest keep the system's text. Each failure has its own
/// source, so a lock that one leaked cannot be released by a later one's descriptor.
#[test]
fn a_failure_at_each_payload_step_leaves_nothing_and_releases_both_locks() {
    for nospace in [false, true] {
        for failing in [
            PayloadStep::Create,
            PayloadStep::Copy,
            PayloadStep::Flush,
            PayloadStep::Directory,
        ] {
            let fixture = fixture("failure-steps");
            let before = snapshot(&fixture.source);
            let staging = RefCell::new(PathBuf::new());
            let at_boundary = Cell::new(None);
            let length = |path: &Path| std::fs::metadata(path).map(|m| m.len()).ok();
            let mut probe = probe(|step, path| {
                // The first file with bytes, or the directory.
                if step != failing || (step != PayloadStep::Directory && length(path) == Some(0)) {
                    return Ok(());
                }
                let staging = staging.borrow();
                let staged = staging.join(path.file_name().unwrap());
                at_boundary.set(Some(match step {
                    PayloadStep::Create => !staged.exists(),
                    PayloadStep::Copy => length(&staged) == Some(0),
                    PayloadStep::Flush => length(&staged) == length(path),
                    PayloadStep::Directory => names(&staging) == names(&fixture.source),
                }));
                Err(match nospace {
                    true => Error::from(Errno::NOSPC),
                    false => Error::other("injected"),
                })
            });
            probe.after_attempt_created =
                Some(Box::new(|path| *staging.borrow_mut() = path.into()));

            let error = fixture.fail(probe);

            assert_eq!(at_boundary.get(), Some(true), "{failing:?}");
            match nospace {
                true => assert!(matches!(error, StorageError::NoSpace), "{error:?}"),
                false => assert!(matches!(&error, StorageError::Io(text) if text == "injected")),
            }
            fixture.assert_nothing_left(&before);
            fixture.finish();
        }
    }
}

/// A failure of the attempt's own allocation, with the real payload selected, ends the copy before
/// any file is copied: nothing exists after the first and a pinned-less directory is kept after
/// the second.
#[test]
fn an_allocation_failure_with_the_real_payload_copies_nothing() {
    for step in [AttemptStep::Allocate, AttemptStep::Pin] {
        let fixture = fixture("failure-allocation");
        let before = snapshot(&fixture.source);
        let reached = Cell::new(false);
        let mut probe = probe(|_, _| {
            reached.set(true);
            Ok(())
        });
        probe.fail_at = Some(step);

        let error = fixture.fail(probe);

        let StorageError::Io(text) = &error else {
            panic!("{error:?}");
        };
        assert!(
            text.contains(&format!("injected failure at {step:?}")),
            "{text}"
        );
        assert!(!reached.get());
        let kept = names(&fixture.root);
        assert_eq!(kept.len(), usize::from(step == AttemptStep::Pin));
        assert!(kept
            .iter()
            .all(|n| n.to_string_lossy().starts_with(".grax-copy-dir-")));
        fixture.assert_destination_claim_free();
        assert_eq!(
            observe(&before, &snapshot(&fixture.source)),
            Observation::Exact
        );
        fixture.finish();
    }
}

/// A file nobody can read ends the copy at its open, with the system's refusal.
#[test]
fn a_nonempty_file_nobody_can_read_refuses_and_leaves_nothing() {
    let fixture = fixture("failure-unreadable");
    let file = fixture.source.join("IDENTITY");
    let before = snapshot(&fixture.source);
    let original = std::fs::metadata(&file).unwrap().permissions();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).unwrap();
    assert!(std::fs::metadata(&file).unwrap().len() > 0);
    assert!(matches!(
        std::fs::File::open(&file),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied
    ));

    let error = fixture.fail(probe(|_, _| Ok(())));
    std::fs::set_permissions(&file, original).unwrap();

    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("Permission denied")),
        "{error:?}"
    );
    fixture.assert_nothing_left(&before);
    fixture.finish();
}

/// While a payload hook blocks, the copy holds the source and the destination against another
/// open in this process, another process and a create; released, it fails and holds nothing.
#[test]
fn a_blocked_payload_holds_the_source_and_destination_until_released() {
    let fixture = fixture("failure-blocked");
    let before = snapshot(&fixture.source);
    let (source, destination) = (&fixture.source, &fixture.destination);
    let error = std::thread::scope(|scope| {
        let (reached, reached_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let copier = scope.spawn(move || {
            let blocked = probe(move |step, _| match step {
                PayloadStep::Copy => {
                    reached.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Err(Error::other("injected"))
                }
                _ => Ok(()),
            });
            copy_database_probed(source, destination, blocked).unwrap_err()
        });
        reached_rx.recv().unwrap();
        assert!(matches!(
            Database::open(source).err(),
            Some(StorageError::DatabaseBusy { .. })
        ));
        assert_eq!(
            run_open_contender(&fixture.authority, CONTENDER_ENTRY),
            Outcome::Busy
        );
        assert!(matches!(
            Database::create(destination).err(),
            Some(StorageError::DatabaseBusy { .. })
        ));
        release.send(()).unwrap();
        copier.join().unwrap()
    });

    assert!(matches!(&error, StorageError::Io(text) if text == "injected"));
    // The refused opens may have rotated the source's log; no other file changed.
    let settled = |snapshot: Snapshot| -> Vec<_> {
        let keep = |(name, _): &(PathBuf, _)| {
            !(name.as_os_str() == "." || name.to_string_lossy().starts_with("LOG"))
        };
        snapshot.into_iter().filter(keep).collect()
    };
    assert_eq!(settled(before), settled(snapshot(&fixture.source)));
    fixture.assert_destination_free();
    fixture.finish();
}

/// A source file replaced by a hook before its destination is made, or after it exists and before
/// the source is opened, is refused unread. The original is moved aside, so the replacement cannot
/// be given its inode again, and put back afterwards.
#[test]
fn a_source_file_replaced_before_it_is_read_is_refused() {
    for at in [PayloadStep::Create, PayloadStep::Copy] {
        let fixture = fixture("failure-replaced");
        let before = snapshot(&fixture.source);
        let current = fixture.source.join("CURRENT");
        let aside = fixture.root.join("aside");

        let error = fixture.fail(probe(|step, path| {
            if step == at && path.ends_with("CURRENT") {
                let bytes = std::fs::read(path)?;
                std::fs::rename(path, &aside)?;
                std::fs::write(path, bytes)?;
            }
            Ok(())
        }));
        std::fs::rename(&aside, &current).unwrap();

        assert!(
            matches!(&error, StorageError::Io(text) if text.contains("while the copy was paused")),
            "{at:?}: {error:?}"
        );
        fixture.assert_nothing_left(&before);
        fixture.finish();
    }
}

/// A directory restored to its owner's mode when dropped, held by descriptor so it is found
/// wherever it has been moved to.
struct Reopened(std::fs::File);

impl Drop for Reopened {
    fn drop(&mut self) {
        let _ = self
            .0
            .set_permissions(std::fs::Permissions::from_mode(0o700));
    }
}

/// A payload failure whose cleanup is refused keeps what it could not remove, names where it is,
/// and still reports the primary failure, here a full device. The retained directory is found by
/// its descriptor, not assumed to be where the attempt began.
#[test]
fn a_refused_cleanup_after_a_payload_failure_names_what_it_kept() {
    let fixture = fixture("failure-cleanup");
    let before = snapshot(&fixture.source);
    let mut held = None;
    let mut probe = probe(|step, _| match step {
        PayloadStep::Directory => Err(Error::from(Errno::NOSPC)),
        _ => Ok(()),
    });
    probe.before_cleanup = Some(Box::new(|staging| {
        // Every file was copied; the directory can then no longer be emptied.
        assert_eq!(names(staging), names(&fixture.source));
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let directory = std::fs::File::from(open(staging, flags, Mode::empty()).unwrap());
        let mode = std::fs::Permissions::from_mode(0o500);
        directory.set_permissions(mode).unwrap();
        held = Some(Reopened(directory));
    }));

    let error = fixture.fail(probe);
    let held = held.expect("the cleanup began");

    let StorageError::Io(text) = &error else {
        panic!("{error:?}");
    };
    assert!(
        text.contains("no space left") && text.contains("cleanup also failed"),
        "{text}"
    );
    // The root holds one residue: the staging directory, or the quarantine that now contains it.
    let [top] = &names(&fixture.root)[..] else {
        panic!("{:?}", names(&fixture.root));
    };
    let top = fixture.root.join(top);
    // Removal failed either in place (one location is reported) or after the quarantine rename
    // (the retained `database-root` and then the quarantine are, in that order); both are asserted.
    let holds = |dir: &Path| dir.metadata().unwrap().ino() == held.0.metadata().unwrap().ino();
    let residue = match holds(&top) {
        true => top.clone(),
        false => top.join("database-root"),
    };
    assert!(holds(&residue), "{}", residue.display());
    assert_eq!(names(&residue), names(&fixture.source));
    let (_, last) = text.rsplit_once("retained at ").expect("residue is named");
    assert_eq!(Path::new(last), top, "{text}");
    if residue != top {
        // The quarantine's own diagnostic follows the complete `database-root` path.
        let first = format!(
            "retained at {}; quarantine removal also failed: ",
            residue.display()
        );
        assert!(text.contains(&first), "{text}");
        assert_eq!(text.matches("retained at ").count(), 2, "{text}");
    }
    assert_eq!(
        observe(&before, &snapshot(&fixture.source)),
        Observation::Exact
    );
    // The destination's claim is free beside the residue.
    drop(Database::create(&fixture.destination).unwrap());
    destroy_database(&fixture.destination).unwrap();
    drop(held);
    fixture.finish();
}
