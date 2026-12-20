//! A copy that fails inside the payload, at publication or in a rollback leaves no destination
//! and no staging (or names exactly what it kept), the source as it was, and both locks released;
//! a full device is its own typed error. Platforms with anchored copy only.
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

use contender::{run_contender_at, run_open_contender, Outcome};
use grax_storage::{
    copy_database_probed, destroy_database, AttemptStep, CopyProbe, Database, PayloadStep,
    PublicationStep, StorageError,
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
    root_authority: TemporaryCleanupAuthority,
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
    let mut root_box = Sandbox::new(root_authority.clone());
    std::fs::create_dir(&root).unwrap();
    root_box.record(&root.join("copy"));
    Fixture {
        source: authority.path().unwrap(),
        destination: root.join("copy"),
        authority,
        root_authority,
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

/// A snapshot without the entries that a refused open of a held store may change: its log and
/// the directory itself.
fn settled(snapshot: Snapshot) -> Vec<(PathBuf, tree_snapshot::Entry)> {
    let keep = |(name, _): &(PathBuf, _)| {
        !(name.as_os_str() == "." || name.to_string_lossy().starts_with("LOG"))
    };
    snapshot.into_iter().filter(keep).collect()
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

    /// A child process opens `path`, which lies in the root.
    fn opens(&self, path: &Path) -> Outcome {
        run_contender_at(&self.root_authority, CONTENDER_ENTRY, false, Some(path))
    }

    /// No lock is still held: a destination that remains is refused as existing, not as busy, so
    /// its claim is free; a child opens the source (its engine lock is free), then this process
    /// does (a lock this process kept would still refuse it, and a child's close could not have
    /// hidden one). The sandboxes are removed with a check. A successful open changes the
    /// source's files, so this follows every snapshot.
    fn finish(mut self) {
        if self.destination.exists() {
            let refused = Database::create(&self.destination).err();
            assert!(matches!(refused, Some(StorageError::TargetExists { .. })));
        }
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

/// Makes `staging` unremovable, holding it by descriptor opened as a directory, never a link.
fn lock_down(staging: &Path) -> Reopened {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = std::fs::File::from(open(staging, flags, Mode::empty()).unwrap());
    let mode = std::fs::Permissions::from_mode(0o500);
    directory.set_permissions(mode).unwrap();
    Reopened(directory)
}

/// What a refused cleanup reports of `top`, the one residue in the root: it is the held directory
/// or holds it as `database-root`, the last `retained at` path is `top`, and a quarantined residue
/// is reported first, by its complete path, followed by the quarantine's own diagnostic.
fn assert_residue(top: &Path, held: &Reopened, text: &str, expected: &[OsString]) -> PathBuf {
    let holds = |dir: &Path| dir.metadata().unwrap().ino() == held.0.metadata().unwrap().ino();
    let residue = match holds(top) {
        true => top.to_path_buf(),
        false => top.join("database-root"),
    };
    assert!(holds(&residue), "{}", residue.display());
    assert_eq!(names(&residue), expected);
    let (_, last) = text.rsplit_once("retained at ").expect("residue is named");
    assert_eq!(Path::new(last), top, "{text}");
    if residue != top {
        let first = format!(
            "retained at {}; quarantine removal also failed: ",
            residue.display()
        );
        assert!(text.contains(&first), "{text}");
        assert_eq!(text.matches("retained at ").count(), 2, "{text}");
    }
    residue
}

impl Fixture {
    /// The complete store a refused cleanup kept opens once its directory is writable again: a
    /// child process opens it, so no engine lock is held, and so does this process, so no claim on
    /// its path is.
    fn assert_retained_store_free(&self, held: Reopened, residue: &Path) {
        drop(held);
        assert_eq!(self.opens(residue), Outcome::Opened);
        drop(Database::open(residue).unwrap());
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
        held = Some(lock_down(staging));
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
    let residue = assert_residue(
        &fixture.root.join(top),
        &held,
        text,
        &names(&fixture.source),
    );
    assert_eq!(
        observe(&before, &snapshot(&fixture.source)),
        Observation::Exact
    );
    // The destination's claim is free beside the residue.
    fixture.assert_destination_claim_free();
    fixture.assert_retained_store_free(held, &residue);
    fixture.finish();
}

fn publishing<'a>(
    hook: impl FnMut(PublicationStep, &Path) -> Result<(), StorageError> + 'a,
) -> CopyProbe<'a> {
    CopyProbe {
        copy_files: true,
        at_publication: Some(Box::new(hook)),
        ..CopyProbe::default()
    }
}

fn injected(full_device: bool) -> StorageError {
    match full_device {
        true => StorageError::NoSpace,
        false => StorageError::Io("injected".to_owned()),
    }
}

fn acting(run: impl FnOnce() -> std::io::Result<()>) -> Result<(), StorageError> {
    run().map_err(|error| StorageError::Io(error.to_string()))
}

fn io_text(error: &StorageError) -> &str {
    match error {
        StorageError::Io(text) => text,
        other => panic!("{other:?}"),
    }
}

/// The step that starts a rollback: the flush after the rename fails.
fn flush_fails(step: PublicationStep) -> Result<(), StorageError> {
    match step {
        PublicationStep::ParentFlush => Err(injected(false)),
        _ => Ok(()),
    }
}

/// A failure at the rename and at the flush after it, generic or a full device, leaves nothing;
/// the full device stays typed.
#[test]
fn a_failed_publication_step_leaves_nothing() {
    for failing in [PublicationStep::Rename, PublicationStep::ParentFlush] {
        for full_device in [false, true] {
            let fixture = fixture("failure-publication");
            let before = snapshot(&fixture.source);
            let probe = publishing(|step, _| {
                if step == failing {
                    let published = failing == PublicationStep::ParentFlush;
                    assert_eq!(fixture.destination.exists(), published);
                    if published {
                        assert_eq!(names(&fixture.destination), names(&fixture.source));
                    }
                    return Err(injected(full_device));
                }
                Ok(())
            });

            let error = fixture.fail(probe);

            match (full_device, failing) {
                (true, _) => assert!(matches!(error, StorageError::NoSpace), "{error:?}"),
                (false, PublicationStep::Rename) => {
                    assert!(io_text(&error).contains("copy publication to"), "{error:?}")
                }
                (false, _) => assert!(matches!(&error, StorageError::Io(t) if t == "injected")),
            }
            fixture.assert_nothing_left(&before);
            fixture.finish();
        }
    }
}

/// A destination made by someone else during the copy is kept, the no-replace rename refuses, and
/// when the cleanup of the attempt is refused too the residue is named beside it.
#[test]
fn an_independent_destination_is_kept_when_the_cleanup_is_refused() {
    let fixture = fixture("failure-independent");
    let before = snapshot(&fixture.source);
    let mut held = None;
    let theirs = RefCell::new(None);
    let mut probe = publishing(|step, _| match step {
        PublicationStep::Rename => acting(|| {
            std::fs::create_dir(&fixture.destination)?;
            std::fs::write(fixture.destination.join("theirs"), b"theirs")?;
            theirs.replace(Some(snapshot(&fixture.destination)));
            Ok(())
        }),
        _ => Ok(()),
    });
    probe.before_cleanup = Some(Box::new(|staging| held = Some(lock_down(staging))));

    let error = fixture.fail(probe);
    let held = held.expect("the cleanup began");

    let text = io_text(&error);
    let primary = format!(
        "io error: copy publication to {} failed: io error: {}; copy staging cleanup also failed: ",
        fixture.destination.display(),
        Error::from(Errno::EXIST)
    );
    assert!(text.starts_with(&primary), "{text}");
    // Their directory is the one they made, with the bytes they wrote, after the cleanup.
    assert_eq!(Some(snapshot(&fixture.destination)), theirs.into_inner());
    let residues: Vec<_> = names(&fixture.root)
        .into_iter()
        .filter(|name| name != "copy")
        .collect();
    let [top] = &residues[..] else {
        panic!("{residues:?}");
    };
    let residue = assert_residue(
        &fixture.root.join(top),
        &held,
        text,
        &names(&fixture.source),
    );
    assert_eq!(snapshot(&fixture.source), before);
    fixture.assert_retained_store_free(held, &residue);
    fixture.finish();
}

/// A rollback whose own flush fails reports both failures, with the destination already absent.
/// In the second row, constructed, someone else creates the destination after the rollback removed
/// the attempt: none of the attempt's files are public and the error is the copy's own.
#[test]
fn a_rollback_flush_reports_both_failures_and_leaves_no_copied_file_public() {
    for recreated in [false, true] {
        let fixture = fixture("failure-rollback-flush");
        let before = snapshot(&fixture.source);
        let theirs = RefCell::new(None);
        let probe = publishing(|step, _| match step {
            PublicationStep::RollbackFlush if recreated => acting(|| {
                std::fs::create_dir(&fixture.destination)?;
                std::fs::write(fixture.destination.join("theirs"), b"theirs")?;
                theirs.replace(Some(snapshot(&fixture.destination)));
                Ok(())
            }),
            PublicationStep::RollbackFlush => {
                assert!(!fixture.destination.exists());
                Err(StorageError::Io("rollback flush failed".to_owned()))
            }
            step => flush_fails(step),
        });

        let error = fixture.fail(probe);

        let text = io_text(&error);
        match recreated {
            false => {
                assert!(text.starts_with("io error: injected;"), "{text}");
                assert!(text.contains("cleanup also failed") && text.contains("rollback flush"));
                fixture.assert_nothing_left(&before);
            }
            true => {
                assert_eq!(text, "injected");
                assert_eq!(names(&fixture.root), ["copy"]);
                assert_eq!(Some(snapshot(&fixture.destination)), theirs.into_inner());
                assert_eq!(snapshot(&fixture.source), before);
            }
        }
        fixture.finish();
    }
}

/// A source lock replaced at the rename step is caught before anything is published: the flush
/// that follows a rename is never reached.
#[test]
fn a_source_lock_replaced_at_the_rename_step_is_caught_before_publication() {
    let fixture = fixture("failure-rename-lock");
    let before = snapshot(&fixture.source);
    let (lock, held) = (
        fixture.source.join("LOCK"),
        fixture.source.join("LOCK.held"),
    );
    let flushed = Cell::new(false);
    let probe = publishing(|step, _| match step {
        PublicationStep::Rename => acting(|| {
            std::fs::rename(&lock, &held)?;
            std::fs::File::create_new(&lock).map(drop)
        }),
        PublicationStep::ParentFlush => {
            flushed.set(true);
            Ok(())
        }
        _ => Ok(()),
    });

    let error = fixture.fail(probe);
    std::fs::remove_file(&lock).unwrap();
    std::fs::rename(&held, &lock).unwrap();

    let text = io_text(&error);
    assert!(
        text.contains("LOCK changed") && !text.contains("also failed"),
        "{text}"
    );
    assert!(!flushed.get(), "the copy was published");
    fixture.assert_nothing_left(&before);
    fixture.finish();
}

/// A source lock replaced while the parent is flushed is caught by the check after it.
#[test]
fn a_source_lock_replaced_during_the_flush_rolls_the_copy_back() {
    let fixture = fixture("failure-late-lock");
    let before = snapshot(&fixture.source);
    let (lock, held) = (
        fixture.source.join("LOCK"),
        fixture.source.join("LOCK.held"),
    );
    let probe = publishing(|step, _| match step {
        PublicationStep::ParentFlush => acting(|| {
            std::fs::rename(&lock, &held)?;
            std::fs::File::create_new(&lock).map(drop)
        }),
        _ => Ok(()),
    });

    let error = fixture.fail(probe);
    std::fs::remove_file(&lock).unwrap();
    std::fs::rename(&held, &lock).unwrap();

    let text = io_text(&error);
    assert!(
        text.contains("LOCK changed") && !text.contains("also failed"),
        "{text}"
    );
    fixture.assert_nothing_left(&before);
    fixture.finish();
}

/// While the flush after the rename is blocked the copy holds the source and the published
/// destination, in this process and against another process; released, it completes and the
/// destination opens.
#[test]
fn a_blocked_flush_holds_the_source_and_the_published_destination() {
    let fixture = fixture("failure-blocked-flush");
    let before = snapshot(&fixture.source);
    let (source, destination) = (&fixture.source, &fixture.destination);
    let published = std::thread::scope(|scope| {
        let (reached, reached_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let copier = scope.spawn(move || {
            let blocked = publishing(move |step, _| {
                if step == PublicationStep::ParentFlush {
                    reached.send(()).unwrap();
                    release_rx.recv().unwrap();
                }
                Ok(())
            });
            copy_database_probed(source, destination, blocked)
        });
        reached_rx.recv().unwrap();
        let published = snapshot(destination);
        let busy =
            |error: Option<StorageError>| matches!(error, Some(StorageError::DatabaseBusy { .. }));
        assert!(busy(Database::open(source).err()));
        assert!(busy(Database::open(destination).err()));
        assert_eq!(fixture.opens(destination), Outcome::Busy);
        assert_eq!(
            run_open_contender(&fixture.authority, CONTENDER_ENTRY),
            Outcome::Busy
        );
        release.send(()).unwrap();
        copier.join().unwrap().unwrap();
        published
    });

    // A refused open may rotate a log, and nothing else changes.
    assert_eq!(settled(snapshot(source)), settled(before));
    assert_eq!(settled(snapshot(destination)), settled(published));
    assert_eq!(fixture.opens(destination), Outcome::Opened);
    destroy_database(destination).unwrap();
    fixture.assert_destination_free();
    fixture.finish();
}

/// A rollback that cannot reach its quarantine leaves the attempt's directory at the destination
/// and says so; a refused claim also leaves the quarantine directory made for it, named.
#[test]
fn a_rollback_that_cannot_reach_its_quarantine_leaves_the_destination_named() {
    for failing in [
        PublicationStep::QuarantineRegistration,
        PublicationStep::QuarantineRename,
    ] {
        let fixture = fixture("failure-quarantine-move");
        let before = snapshot(&fixture.source);
        let probe = publishing(|step, _| match step == failing {
            true => Err(StorageError::Io("quarantine refused".to_owned())),
            false => flush_fails(step),
        });

        let error = fixture.fail(probe);

        let text = io_text(&error);
        let retained = |path: &Path| format!("retained at {}", path.display());
        assert!(
            text.starts_with("io error: injected; copy staging cleanup also failed: "),
            "{text}"
        );
        assert!(text.contains("quarantine refused"), "{text}");
        assert!(text.contains(&retained(&fixture.destination)), "{text}");
        let quarantines: Vec<_> = names(&fixture.root)
            .into_iter()
            .filter(|name| name != "copy")
            .collect();
        match failing {
            PublicationStep::QuarantineRename => assert!(quarantines.is_empty()),
            _ => {
                let [quarantine] = &quarantines[..] else {
                    panic!("{quarantines:?}");
                };
                assert!(
                    text.ends_with(&retained(&fixture.root.join(quarantine))),
                    "{text}"
                );
            }
        }
        assert_eq!(
            text.matches("retained at ").count(),
            1 + quarantines.len(),
            "{text}"
        );
        assert_eq!(names(&fixture.destination), names(&fixture.source));
        assert_eq!(snapshot(&fixture.source), before);
        assert_eq!(fixture.opens(&fixture.destination), Outcome::Opened);
        fixture.finish();
    }
}

/// A rollback that cannot reach its quarantine and cannot remove the directory it made for it
/// reports the removal failure beside the refused move, and names the quarantine it left.
#[test]
fn a_rollback_that_cannot_remove_its_unused_quarantine_reports_both_failures() {
    let fixture = fixture("failure-quarantine-removal");
    let before = snapshot(&fixture.source);
    let quarantine = RefCell::new(PathBuf::new());
    let probe = publishing(|step, path| match step {
        PublicationStep::QuarantineRegistration => {
            quarantine.replace(path.to_path_buf());
            Ok(())
        }
        PublicationStep::QuarantineRename => {
            acting(|| std::fs::write(quarantine.borrow().join("blocker"), b"blocker"))?;
            Err(StorageError::Io("quarantine refused".to_owned()))
        }
        step => flush_fails(step),
    });

    let error = fixture.fail(probe);

    let (text, quarantine) = (io_text(&error), quarantine.into_inner());
    assert!(text.starts_with(&injected(false).to_string()), "{text}");
    assert!(text.contains("quarantine refused"), "{text}");
    let removal = format!(
        "retained at {}; retained at {}; quarantine removal also failed: {}",
        fixture.destination.display(),
        quarantine.display(),
        Error::from(Errno::NOTEMPTY)
    );
    assert!(text.ends_with(&removal), "{text}");
    assert_eq!(names(&quarantine), ["blocker"]);
    let mut parent = vec![
        fixture.destination.file_name().unwrap().to_owned(),
        quarantine.file_name().unwrap().to_owned(),
    ];
    parent.sort();
    assert_eq!(names(&fixture.root), parent);
    assert_eq!(names(&fixture.destination), names(&fixture.source));
    assert_eq!(snapshot(&fixture.source), before);
    assert_eq!(fixture.opens(&fixture.destination), Outcome::Opened);
    fixture.finish();
}

/// A rollback that cannot finish removing what it moved keeps it where it is and names it, never
/// restoring it to the destination. While it removes, the quarantined pathname is claimed against
/// other use. Row 1: the second removal fails. Row 2: the directory holding the quarantine cannot
/// be written, so the emptied quarantine cannot be removed.
#[test]
fn a_rollback_that_cannot_finish_removing_names_what_it_kept() {
    for unwritable in [false, true] {
        let fixture = fixture("failure-removal");
        let before = snapshot(&fixture.source);
        let (calls, first) = (Cell::new(0), RefCell::new(OsString::new()));
        let mut held = None;
        let probe = publishing(|step, entry| {
            if step == PublicationStep::Removal {
                if calls.replace(calls.get() + 1) == 0 {
                    let busy = |error: Option<StorageError>| {
                        matches!(error, Some(StorageError::DatabaseBusy { .. }))
                    };
                    let staged = entry.parent().unwrap();
                    assert!(busy(Database::open(staged).err()));
                    assert!(busy(destroy_database(staged).err()));
                    first.replace(entry.file_name().unwrap().to_owned());
                    if unwritable {
                        held = Some(lock_down(&fixture.root));
                    }
                } else if !unwritable {
                    return Err(StorageError::Io("removal refused".to_owned()));
                }
            }
            flush_fails(step)
        });

        let error = fixture.fail(probe);
        drop(held);

        let text = io_text(&error);
        let [quarantine] = &names(&fixture.root)[..] else {
            panic!("{:?}", names(&fixture.root));
        };
        let quarantine = fixture.root.join(quarantine);
        let staged = quarantine.join("database-root");
        assert!(
            text.starts_with("io error: injected; copy staging cleanup also failed"),
            "{text}"
        );
        assert!(
            text.ends_with(&format!("retained at {}", quarantine.display())),
            "{text}"
        );
        match unwritable {
            true => {
                assert!(text.contains("Permission denied"), "{text}");
                assert!(names(&quarantine).is_empty());
            }
            false => {
                let mut left = names(&fixture.source);
                left.retain(|name| *name != *first.borrow());
                assert_eq!(names(&staged), left);
                assert!(text.contains("removal refused"), "{text}");
                assert!(text.contains(&format!(
                    "retained at {}; quarantine removal",
                    staged.display()
                )));
            }
        }
        assert!(!fixture.destination.exists());
        fixture.assert_destination_claim_free();
        assert_eq!(snapshot(&fixture.source), before);
        fixture.finish();
    }
}

/// An object put in place of the attempt's directory is never published or removed: replacing the
/// staging directory before the rename refuses the publication; replacing the destination before
/// the rollback refuses it (`destination replaced`); a destination that left its place before the
/// rollback's rename is reported as unknown.
#[test]
fn a_replaced_directory_is_never_published_or_removed() {
    for step in [
        PublicationStep::Rename,
        PublicationStep::ParentFlush,
        PublicationStep::QuarantineRename,
    ] {
        let fixture = fixture("failure-replaced");
        let before = snapshot(&fixture.source);
        let aside = fixture.root.join("aside");
        let victim = RefCell::new(PathBuf::new());
        let probe = publishing(|at, path| {
            if at == step {
                victim.replace(path.to_path_buf());
                acting(|| {
                    std::fs::rename(path, &aside)?;
                    if step != PublicationStep::QuarantineRename {
                        std::fs::create_dir(path)?;
                        std::fs::write(path.join("impostor"), b"theirs")?;
                    }
                    Ok(())
                })?;
                if step == PublicationStep::QuarantineRename {
                    return Err(StorageError::Io("quarantine refused".to_owned()));
                }
            }
            flush_fails(at)
        });

        let error = fixture.fail(probe);

        let (text, victim) = (io_text(&error), victim.into_inner());
        let unknown = format!("state of {} unknown", fixture.destination.display());
        let mut expected = vec![OsString::from("aside")];
        match step {
            PublicationStep::Rename => assert!(text.contains("identity changed"), "{text}"),
            PublicationStep::ParentFlush => {
                assert!(text.contains("destination replaced"), "{text}")
            }
            _ => {
                assert!(text.starts_with("io error: injected; copy staging cleanup also"));
                assert!(text.contains("quarantine refused") && text.contains(&unknown));
            }
        }
        if step != PublicationStep::QuarantineRename {
            assert_eq!(names(&victim), ["impostor"]);
            assert_eq!(std::fs::read(victim.join("impostor")).unwrap(), b"theirs");
            expected.push(victim.file_name().unwrap().to_owned());
        }
        expected.sort();
        assert_eq!(names(&fixture.root), expected);
        assert_eq!(names(&aside), names(&fixture.source));
        assert_eq!(snapshot(&fixture.source), before);
        assert_eq!(fixture.opens(&aside), Outcome::Opened);
        if !fixture.destination.exists() {
            fixture.assert_destination_claim_free();
        }
        fixture.finish();
    }
}

/// A constructed scenario: the attempt's directory is replaced by another object inside the
/// quarantine and the destination is recreated, so the object cannot be put back. It is kept where
/// it is, the failed putting back is reported with the system's error and where everything stays,
/// and nothing is removed.
#[test]
fn an_object_that_cannot_be_put_back_is_kept_and_reported() {
    let fixture = fixture("failure-recreated-during");
    let before = snapshot(&fixture.source);
    let probe = publishing(|step, staged| match step {
        PublicationStep::Quarantined => acting(|| {
            std::fs::rename(staged, staged.parent().unwrap().join("aside"))?;
            std::fs::create_dir(staged)?;
            std::fs::write(staged.join("impostor"), b"theirs")?;
            std::fs::create_dir(&fixture.destination)?;
            std::fs::write(fixture.destination.join("theirs"), b"theirs")
        }),
        step => flush_fails(step),
    });

    let error = fixture.fail(probe);

    let text = io_text(&error);
    let [quarantine] = &names(&fixture.root)
        .into_iter()
        .filter(|name| name != "copy")
        .collect::<Vec<_>>()[..]
    else {
        panic!("{:?}", names(&fixture.root));
    };
    let quarantine = fixture.root.join(quarantine);
    let staged = quarantine.join("database-root");
    let restoring = format!(
        "restoring an object that is not the attempt's directory to {} failed: io error: {}",
        fixture.destination.display(),
        Error::from(Errno::EXIST)
    );
    let residue = format!(
        "{restoring}; retained at {}; quarantine removal also failed: ",
        staged.display()
    );
    assert!(
        text.starts_with("io error: injected; copy staging cleanup also failed: "),
        "{text}"
    );
    assert!(text.contains(&residue), "{text}");
    assert!(
        text.ends_with(&format!("retained at {}", quarantine.display())),
        "{text}"
    );
    assert_eq!(names(&quarantine), ["aside", "database-root"]);
    assert_eq!(names(&staged), ["impostor"]);
    assert_eq!(std::fs::read(staged.join("impostor")).unwrap(), b"theirs");
    assert_eq!(names(&quarantine.join("aside")), names(&fixture.source));
    assert_eq!(names(&fixture.destination), ["theirs"]);
    assert_eq!(
        std::fs::read(fixture.destination.join("theirs")).unwrap(),
        b"theirs"
    );
    assert_eq!(snapshot(&fixture.source), before);
    assert_eq!(fixture.opens(&quarantine.join("aside")), Outcome::Opened);
    fixture.finish();
}
