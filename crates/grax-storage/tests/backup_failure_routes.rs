//! A backup that fails at any step leaves the destination as the route says, an untouched source,
//! released locks and staging that is removed or exactly what the error names. Failures are made
//! through the probe and through hooks that change the staging directory. Platforms with anchored
//! copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use backup_support::{
    assert_flat, assert_reusable, hold_lock, identity, inventory, lockable, names, quiet_source,
    watch_cleanup, Baseline, Inventory, Workspace, BOUND, CONTENDER,
};
use contender::Outcome;
use grax_core::{CancellationToken, Deadline};
use grax_storage::{
    destroy_database, AttemptStep, BackupLimits, BackupProbe, BackupStep, Database,
    PublicationStep, StepHook, StorageError,
};
use grax_testkit::{RunningTemporaryProcess, TemporaryProcessWaitTimeoutError};

type Slot<T> = Arc<Mutex<Option<T>>>;

fn slot<T>() -> Slot<T> {
    Arc::new(Mutex::new(None))
}

struct Fixture {
    database: Database,
    work: Workspace,
}

fn fixture(tag: &str) -> Fixture {
    let work = Workspace::new(tag);
    let database = quiet_source(&work.path("source"));
    Fixture { database, work }
}

/// What a route leaves: the number of `.grax-copy-dir-*` and `.grax-destroy-*` entries beside the
/// destination, and whether the destination is left alone (it exists, or is not ours to use).
#[derive(Clone, Copy)]
struct Expect {
    staging: usize,
    destroy: usize,
    leave: bool,
}

const CLEAN: Expect = Expect {
    staging: 0,
    destroy: 0,
    leave: false,
};

fn left(staging: usize, destroy: usize) -> Expect {
    Expect {
        staging,
        destroy,
        leave: false,
    }
}

/// How a failed call ended, and what the call made first.
struct Failed {
    error: StorageError,
    probe: BackupProbe,
    /// The staging directory the call made, and its identity then.
    staging: Option<(PathBuf, (u64, u64))>,
}

impl Failed {
    fn text(&self) -> String {
        self.error.to_string()
    }

    fn staging(&self) -> &Path {
        &self.staging.as_ref().expect("a staging directory").0
    }

    /// The staging directory is the one retained: named, still there, and the same directory.
    fn assert_retained(&self) {
        let (path, id) = self.staging.as_ref().expect("a staging directory");
        assert!(
            self.text()
                .contains(&format!("retained at {}", path.display())),
            "{}",
            self.text()
        );
        assert_eq!(identity(path), *id);
    }
}

/// The entries of `root` that start with `prefix`, as paths.
fn entries(root: &Path, prefix: &str) -> Vec<PathBuf> {
    names(root)
        .into_iter()
        .filter(|name| name.starts_with(prefix))
        .map(|name| root.join(name))
        .collect()
}

fn staging_in(root: &Path) -> PathBuf {
    entries(root, ".grax-copy-dir-")
        .pop()
        .expect("the staging directory")
}

impl Fixture {
    fn destination(&self) -> PathBuf {
        self.work.path("backup")
    }

    fn fails(&self, probe: BackupProbe, expect: Expect) -> Failed {
        self.fails_at(&self.destination(), probe, expect)
    }

    /// Runs a backup that must fail, within the bound, and then checks the route's outcome:
    /// residue, destination, and the common checks. A destination that is ours and absent then
    /// takes `create` and a retried backup.
    fn fails_at(&self, destination: &Path, mut probe: BackupProbe, expect: Expect) -> Failed {
        let made = slot::<(PathBuf, (u64, u64))>();
        let record = Arc::clone(&made);
        let mut inner = probe.after_attempt_created.take();
        probe.after_attempt_created = Some(Box::new(move |path| {
            *record.lock().unwrap() = Some((path.to_owned(), identity(path)));
            if let Some(hook) = inner.as_mut() {
                hook(path);
            }
        }));
        let cleanups = watch_cleanup(&mut probe);
        let baseline = Baseline::capture(&self.database);
        let error = self
            .database
            .backup_probed(destination, BackupLimits::default(), &mut probe)
            .expect_err("the backup was meant to fail");
        let staging = made.lock().unwrap().take();
        assert_flat(&cleanups, "");
        // A route that made staging and did not retain it ran a cleanup that listed it.
        if staging.is_some() && expect.staging == 0 {
            assert!(!cleanups.lock().unwrap().is_empty());
        }
        assert_eq!(
            entries(&self.work.root, ".grax-copy-dir-").len(),
            expect.staging
        );
        assert_eq!(
            entries(&self.work.root, ".grax-destroy-").len(),
            expect.destroy
        );
        // Whatever staging is kept, a process can take its outer lock: it was released on return.
        for kept in entries(&self.work.root, ".grax-copy-dir-") {
            let lock = kept.join("LOCK");
            assert!(
                !lock.exists() || lockable(self.work.authority(), &lock),
                "{lock:?}"
            );
        }
        if !expect.leave {
            assert_reusable(&self.database, destination);
        }
        baseline.assert_untouched(&self.database, &self.work);
        Failed {
            error,
            probe,
            staging,
        }
    }
}

/// A probe whose hook runs `act` with the staging directory each time `step` is passed.
fn at(step: BackupStep, root: &Path, act: impl Fn(&Path) + Send + 'static) -> BackupProbe {
    let root = root.to_owned();
    BackupProbe {
        at_step: Some(StepHook::new(move |passed| {
            if passed == step {
                act(&staging_in(&root));
            }
        })),
        ..Default::default()
    }
}

fn busy<T>(result: Result<T, StorageError>) {
    assert!(
        matches!(result, Err(StorageError::DatabaseBusy { .. })),
        "{:?}",
        result.err()
    );
}

fn not_a_store<T>(result: Result<T, StorageError>) {
    let error = result.err().expect("no store opens here");
    assert!(
        !matches!(error, StorageError::DatabaseBusy { .. }),
        "{error}"
    );
}

#[test]
fn a_destination_that_cannot_be_used_is_refused_with_nothing_created() {
    let fixture = fixture("routes-destination");
    let work = &fixture.work;
    let (taken, elsewhere) = (work.path("taken"), work.path("elsewhere"));
    std::fs::create_dir(&taken).unwrap();
    std::fs::write(taken.join("keep"), b"kept").unwrap();
    std::fs::create_dir(&elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, work.path("parent-link")).unwrap();
    std::os::unix::fs::symlink(work.path("nowhere"), work.path("dangling")).unwrap();
    let taken_id = identity(&taken);
    let leave = Expect {
        leave: true,
        ..CLEAN
    };
    for destination in [
        taken.clone(),
        work.path("source"),
        work.path("source").join("inside"),
        work.path("parent-link").join("backup"),
        work.path("dangling"),
        work.path("absent-parent").join("backup"),
    ] {
        let failed = fixture.fails_at(&destination, BackupProbe::default(), leave);
        // Refused at admission: nothing was allocated or asked of the engine.
        assert!(
            !failed.probe.reached.contains(&BackupStep::Allocated),
            "{destination:?}"
        );
        assert_eq!(failed.probe.engine_calls, 0);
    }
    assert_eq!(
        (names(&taken), identity(&taken)),
        (vec!["keep".to_owned()], taken_id)
    );
    assert_eq!(std::fs::read(taken.join("keep")).unwrap(), b"kept");
    assert!(names(&elsewhere).is_empty());
    assert!(!work.path("source").join("inside").exists());
    assert!(!work.path("nowhere").exists() && !work.path("absent-parent").exists());
    assert_eq!(
        std::fs::read_link(work.path("dangling")).unwrap(),
        work.path("nowhere")
    );
}

#[test]
fn a_failed_allocation_creates_nothing() {
    let fixture = fixture("routes-allocate");
    let probe = BackupProbe {
        fail_at: Some(AttemptStep::Allocate),
        ..Default::default()
    };
    let failed = fixture.fails(probe, CLEAN);
    assert_eq!(failed.probe.engine_calls, 0);
    assert!(failed.staging.is_none());
}

#[test]
fn a_failed_pin_keeps_an_unlocked_staging_directory_and_names_it() {
    let fixture = fixture("routes-pin");
    let probe = BackupProbe {
        fail_at: Some(AttemptStep::Pin),
        ..Default::default()
    };
    let failed = fixture.fails(probe, left(1, 0));
    let staging = staging_in(&fixture.work.root);
    assert!(failed
        .text()
        .contains("retaining unverified private directory"));
    assert!(
        failed.text().contains(&staging.display().to_string()),
        "{}",
        failed.text()
    );
    assert!(!names(&staging).contains(&"LOCK".to_owned()));
}

#[test]
fn a_checkpoint_name_that_is_already_there_is_refused_before_the_engine() {
    let fixture = fixture("routes-present");
    let probe = at(BackupStep::Allocated, &fixture.work.root, |staging| {
        std::fs::create_dir(staging.join("checkpoint")).unwrap();
    });
    let failed = fixture.fails(probe, left(1, 0));
    failed.assert_retained();
    assert_eq!(failed.probe.engine_calls, 0);
    assert_eq!(names(failed.staging()), ["LOCK", "checkpoint"]);
}

#[test]
fn an_engine_that_fails_leaves_the_unlocked_child_it_found_and_keeps_staging() {
    let fixture = fixture("routes-engine");
    let probe = at(BackupStep::BeforeEngine, &fixture.work.root, |staging| {
        std::fs::create_dir(staging.join("checkpoint")).unwrap();
    });
    let failed = fixture.fails(probe, left(1, 0));
    failed.assert_retained();
    assert_eq!(failed.probe.engine_calls, 1);
    assert_eq!(names(failed.staging()), ["LOCK", "checkpoint"]);
    assert!(names(&failed.staging().join("checkpoint")).is_empty());
}

#[test]
fn a_full_device_at_the_checkpoint_is_typed_through_the_engine_adapter() {
    let fixture = fixture("routes-space");
    let probe = BackupProbe {
        engine_error: Some("IO error: No space left on device".to_owned()),
        ..Default::default()
    };
    let failed = fixture.fails(probe, CLEAN);
    assert!(
        matches!(failed.error, StorageError::NoSpace),
        "{}",
        failed.text()
    );
    assert_eq!(failed.probe.engine_calls, 1);
    // The full device may be the destination's, so the source still takes writes.
    assert!(fixture.database.write_refusal().is_none());
}

type Plant = Box<dyn Fn(&Path, &Path) + Send>;

/// Runs a backup whose engine-done hook plants something at `checkpoint/LOCK` (`make` builds the
/// planting from the fixture; it gets that path and the source's). The call must keep staging
/// with the child's whole inventory exactly as the hook left it.
fn foreign_lock(
    tag: &str,
    make: impl FnOnce(&Fixture) -> Plant,
    after: impl FnOnce(&Fixture, &Failed),
) {
    let fixture = fixture(tag);
    let (plant, source) = (make(&fixture), fixture.work.path("source"));
    let planted = slot::<Inventory>();
    let record = Arc::clone(&planted);
    let probe = at(BackupStep::EngineDone, &fixture.work.root, move |staging| {
        let child = staging.join("checkpoint");
        plant(&child.join("LOCK"), &source);
        *record.lock().unwrap() = Some(inventory(&child));
    });
    let failed = fixture.fails(probe, left(1, 0));
    failed.assert_retained();
    assert_eq!(failed.probe.engine_calls, 1);
    let child = failed.staging().join("checkpoint");
    let now = inventory(&child);
    assert_eq!(Some(&now), planted.lock().unwrap().as_ref());
    assert!(now.iter().any(|entry| entry.0 == "CURRENT"));
    after(&fixture, &failed);
}

#[test]
fn a_plain_lock_file_in_the_checkpoint_keeps_staging_untouched() {
    foreign_lock(
        "routes-lock-file",
        |_| Box::new(|lock, _| std::fs::write(lock, b"foreign").unwrap()),
        |_, failed| {
            let lock = failed.staging().join("checkpoint").join("LOCK");
            assert_eq!(std::fs::read(lock).unwrap(), b"foreign");
        },
    );
}

const FIFO_KEPT: i32 = 40;
const FIFO_WRONG: i32 = 41;

/// The child of the FIFO witness. Given `GRAX_FIFO_DIR` it backs up a store whose checkpoint lock
/// the engine-done hook replaces with a FIFO, runs the common checks that need no other process,
/// then holds the source open until the parent has looked, and exits with `FIFO_KEPT` only if
/// the call failed with the staging named at its exact path, the child exactly as planted, and
/// one staging directory left. A call that opens the FIFO blocks here, and the parent kills it.
/// Does nothing in an ordinary run.
#[test]
fn fifo_child_entrypoint() {
    let Some(dir) = std::env::var_os("GRAX_FIFO_DIR") else {
        return;
    };
    let (dir, markers) = (
        PathBuf::from(dir),
        PathBuf::from(std::env::var_os("GRAX_FIFO_MARKERS").unwrap()),
    );
    std::fs::create_dir(&dir).unwrap();
    let database = quiet_source(&dir.join("source"));
    let planted = slot::<Inventory>();
    let record = Arc::clone(&planted);
    let mut probe = at(BackupStep::EngineDone, &dir, move |staging| {
        let child = staging.join("checkpoint");
        let made = Command::new("mkfifo").arg(child.join("LOCK")).status();
        assert!(made.unwrap().success());
        *record.lock().unwrap() = Some(inventory(&child));
    });
    let mut baseline = Baseline::capture(&database);
    let error = database
        .backup_probed(dir.join("backup"), BackupLimits::default(), &mut probe)
        .expect_err("the backup was meant to fail");
    let staging = staging_in(&dir);
    let kept = error
        .to_string()
        .contains(&format!("retained at {}", staging.display()))
        && Some(inventory(&staging.join("checkpoint"))) == planted.lock().unwrap().take()
        && entries(&dir, ".grax-copy-dir-").len() == 1
        && entries(&dir, ".grax-destroy-").is_empty();
    baseline.assert_same(&database);
    let lane = CancellationToken::new();
    drop(
        database
            .begin_write_controlled(&lane, Some(Deadline::after(BOUND)))
            .unwrap(),
    );
    assert_reusable(&database, &dir.join("backup"));
    database.backup(dir.join("claim-reuse")).unwrap();
    // The source stays open here until the parent has tried it from another process.
    std::fs::write(markers.join("ready"), b"").unwrap();
    let started = Instant::now();
    while !markers.join("stop").exists() && started.elapsed() < BOUND {
        std::thread::sleep(Duration::from_millis(10));
    }
    // Only a release by the parent is a success; a wait that ran out is not.
    let released = markers.join("stop").exists();
    std::process::exit(if kept && released {
        FIFO_KEPT
    } else {
        FIFO_WRONG
    });
}

/// Kills and reaps a child that did not do what the test needs, then fails the test.
fn give_up(child: RunningTemporaryProcess, why: &str) -> ! {
    let reaped = child.kill_and_wait().expect("the child was reaped");
    drop(reaped.into_authority());
    panic!("{why}");
}

#[test]
fn a_fifo_as_the_checkpoint_lock_is_never_opened() {
    let work = Workspace::new("routes-lock-fifo");
    let (dir, markers) = (work.path("fifo"), work.path("fifo-markers"));
    std::fs::create_dir(&markers).unwrap();
    let exe = std::env::current_exe().unwrap();
    let child = RunningTemporaryProcess::spawn(work.authority(), |_| {
        Command::new(exe)
            .args(["--exact", "fifo_child_entrypoint", "--nocapture"])
            .env("GRAX_FIFO_DIR", &dir)
            .env("GRAX_FIFO_MARKERS", &markers)
            .stdout(Stdio::null())
            .spawn()
    })
    .expect("spawn the FIFO child");
    let started = Instant::now();
    while !markers.join("ready").exists() {
        if started.elapsed() >= BOUND {
            give_up(child, "the backup blocked on the FIFO, or the child failed");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    // The child holds its source open: another process is refused.
    let source = dir.join("source");
    let outcome = contender::run_contender_at(work.authority(), CONTENDER, false, Some(&source));
    // The child is alive and the backup has returned: a leaked outer lock would still be held.
    let staging = staging_in(&dir);
    assert!(lockable(work.authority(), &staging.join("LOCK")));
    std::fs::write(markers.join("stop"), b"").unwrap();
    match child.wait_timeout(BOUND) {
        Ok(ended) => assert_eq!(ended.status().code(), Some(FIFO_KEPT)),
        Err(TemporaryProcessWaitTimeoutError::TimedOut(late)) => {
            give_up(late, "the child did not exit")
        }
        Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
            give_up(error.into_running(), "waiting for the FIFO child failed")
        }
    }
    assert_eq!(outcome, Outcome::Busy);
    assert_eq!(
        entries(&dir, ".grax-copy-dir-"),
        std::slice::from_ref(&staging)
    );
    assert!(entries(&dir, ".grax-destroy-").is_empty());
    let lock = staging.join("checkpoint").join("LOCK");
    assert!(!std::fs::symlink_metadata(lock).unwrap().is_file());
}

#[test]
fn a_link_to_the_sources_lock_keeps_staging_and_the_source_held() {
    foreign_lock(
        "routes-lock-link",
        |_| Box::new(|lock, source| std::fs::hard_link(source.join("LOCK"), lock).unwrap()),
        |fixture, failed| {
            let lock = failed.staging().join("checkpoint").join("LOCK");
            assert_eq!(
                identity(&lock),
                identity(&fixture.work.path("source").join("LOCK"))
            );
        },
    );
}

#[test]
fn a_lock_another_process_holds_on_the_checkpoint_keeps_staging_and_refuses_openers() {
    let held = slot::<backup_support::Holder>();
    let keep = Arc::clone(&held);
    foreign_lock(
        "routes-foreign-lock",
        move |fixture| {
            let authority = fixture.work.authority().clone();
            let markers = fixture.work.path("markers");
            Box::new(move |lock, _| {
                std::fs::write(lock, b"").unwrap();
                *keep.lock().unwrap() = Some(hold_lock(&authority, &markers, lock));
            })
        },
        |fixture, failed| {
            let child = failed.staging().join("checkpoint");
            busy(Database::open(&child));
            let authority = fixture.work.authority();
            assert!(!lockable(authority, &child.join("LOCK")));
            held.lock().unwrap().as_mut().unwrap().release();
            assert!(lockable(authority, &child.join("LOCK")));
        },
    );
}

#[test]
fn a_failure_after_the_child_lock_empties_the_child_and_removes_staging() {
    let fixture = fixture("routes-after-lock");
    // A read of the engine's tables that fails during the inspection.
    let properties = BackupProbe {
        fail_properties: true,
        ..Default::default()
    };
    let failed = fixture.fails(properties, CLEAN);
    assert!(
        failed.text().contains("injected failure reading tables"),
        "{}",
        failed.text()
    );
    // An entry the engine would never write, found once the child is locked.
    let stray = at(BackupStep::ChildLocked, &fixture.work.root, |staging| {
        std::fs::write(staging.join("checkpoint").join("stray.txt"), b"x").unwrap();
    });
    let failed = fixture.fails(stray, CLEAN);
    assert!(
        failed.text().contains("is not an engine file"),
        "{}",
        failed.text()
    );
    assert!(failed.probe.reached.contains(&BackupStep::MoveUp));
}

#[test]
fn a_failing_hide_or_move_removes_staging_and_spares_a_neighbour() {
    let fixture = fixture("routes-moves");
    std::fs::write(fixture.work.path("neighbour"), b"mine").unwrap();
    // The hide, the move of the first payload file, and the move of `CURRENT` after the rest.
    let hide = at(BackupStep::BeforeHide, &fixture.work.root, |staging| {
        std::fs::write(staging.join("checkpoint").join("CURRENT.pending"), b"x").unwrap();
    });
    let first = at(BackupStep::AfterHide, &fixture.work.root, |staging| {
        for name in names(&staging.join("checkpoint")) {
            if !name.starts_with("CURRENT") && name != "LOCK" {
                std::fs::write(staging.join(name), b"x").unwrap();
            }
        }
    });
    let last = at(BackupStep::AfterHide, &fixture.work.root, |staging| {
        std::fs::write(staging.join("CURRENT"), b"x").unwrap();
    });
    for (label, probe) in [("hide", hide), ("first", first), ("last", last)] {
        let failed = fixture.fails(probe, CLEAN);
        assert!(
            failed.text().contains("exist"),
            "{label}: {}",
            failed.text()
        );
        assert!(
            failed.probe.reached.contains(&BackupStep::MoveUp),
            "{label}"
        );
        assert_eq!(
            std::fs::read(fixture.work.path("neighbour")).unwrap(),
            b"mine"
        );
    }
}

#[test]
fn a_failing_directory_flush_removes_staging() {
    let fixture = fixture("routes-flush");
    let probe = BackupProbe {
        fail_flush: true,
        ..Default::default()
    };
    let failed = fixture.fails(probe, CLEAN);
    assert!(
        failed.text().contains("injected failure flushing"),
        "{}",
        failed.text()
    );
    assert!(failed.probe.reached.contains(&BackupStep::Flush));
}

#[test]
fn a_failing_child_removal_keeps_staging_and_reports_the_child_as_left() {
    for lock_present in [true, false] {
        let fixture = fixture("routes-removal");
        let during = slot::<Inventory>();
        let record = Arc::clone(&during);
        let authority = fixture.work.authority().clone();
        let mut probe = at(
            BackupStep::CurrentUnlinked,
            &fixture.work.root,
            move |staging| {
                let child = staging.join("checkpoint");
                // Held by this call, in both variants: nothing else can open or lock the child.
                busy(Database::open(&child));
                assert!(!lockable(&authority, &child.join("LOCK")));
                if !lock_present {
                    std::fs::remove_file(child.join("LOCK")).unwrap();
                }
                *record.lock().unwrap() = Some(inventory(&child));
            },
        );
        probe.expire_at = Some(BackupStep::EngineReturned);
        probe.fail_child_removal = true;
        let failed = fixture.fails(probe, left(1, 0));
        failed.assert_retained();
        let child = failed.staging().join("checkpoint");
        // The same entries with the same identities, sizes and modes as the hook left them.
        let left_over = inventory(&child);
        assert_eq!(Some(&left_over), during.lock().unwrap().as_ref());
        let has = |name: &str| left_over.iter().any(|entry| entry.0 == name);
        assert_eq!(has("LOCK"), lock_present);
        assert!(!has("CURRENT") && !has("CURRENT.pending"));
        assert!(left_over.len() > usize::from(lock_present));
        // Released on return: refused for lack of a store, no longer for being held.
        not_a_store(Database::open(failed.staging()));
        not_a_store(Database::open(&child));
        if lock_present {
            assert!(lockable(fixture.work.authority(), &child.join("LOCK")));
        }
    }
}

/// The staging directory with the child inside it, listed.
type Tree = (Inventory, Option<Inventory>);
type Displaced = (Fixture, Failed, Option<(u64, u64)>, Tree);
fn tree(directory: &Path) -> Tree {
    let child = directory.join("checkpoint");
    (
        inventory(directory),
        child.is_dir().then(|| inventory(&child)),
    )
}

/// Where a test displaces the staging directory.
#[derive(Clone, Copy, Debug)]
enum Where {
    Step(BackupStep),
    /// At the rename that would publish it.
    Rename,
    /// At a step, with the time limit then spent.
    Expiring(BackupStep),
}

/// Each place, the engine calls made by then, and whether the checkpoint child still exists.
const PLACES: [(Where, u64, bool); 4] = [
    (Where::Step(BackupStep::BeforeEngine), 0, false),
    (Where::Step(BackupStep::EngineDone), 1, true),
    (Where::Rename, 1, false),
    (Where::Expiring(BackupStep::Flush), 1, false),
];

/// Moves the staging directory aside at `place`, and with `replace` makes a new directory in its
/// place. The replacement's identity and the moved directory's whole tree are recorded.
fn displaced(tag: &str, place: Where, replace: bool) -> Displaced {
    let fixture = fixture(tag);
    let made = slot::<(u64, u64)>();
    let moved = slot::<Tree>();
    let (record, listed) = (Arc::clone(&made), Arc::clone(&moved));
    let act = move |staging: &Path| {
        *listed.lock().unwrap() = Some(tree(staging));
        std::fs::rename(staging, aside(staging)).unwrap();
        if replace {
            std::fs::create_dir(staging).unwrap();
            *record.lock().unwrap() = Some(identity(staging));
        }
    };
    let probe = match place {
        Where::Step(step) => at(step, &fixture.work.root, act),
        Where::Expiring(step) => BackupProbe {
            expire_at: Some(step),
            ..at(step, &fixture.work.root, act)
        },
        Where::Rename => {
            let root = fixture.work.root.clone();
            BackupProbe {
                at_publication: Some(Box::new(move |step, _| {
                    if step == PublicationStep::Rename {
                        act(&staging_in(&root));
                    }
                    Ok(())
                })),
                ..Default::default()
            }
        }
    };
    let failed = fixture.fails(probe, left(1 + usize::from(replace), 0));
    let replacement = made.lock().unwrap().take();
    let before = moved.lock().unwrap().take().unwrap();
    (fixture, failed, replacement, before)
}

fn aside(staging: &Path) -> PathBuf {
    staging.with_extension("aside")
}

#[test]
fn a_replaced_staging_directory_is_named_and_never_removed() {
    for (place, engine, has_child) in PLACES {
        let (_work, failed, replacement, before) = displaced("routes-replaced", place, true);
        let (path, original) = failed.staging.clone().unwrap();
        assert!(
            failed.text().contains("staging directory replaced"),
            "{place:?}: {}",
            failed.text()
        );
        assert!(
            failed.text().contains(&path.display().to_string()),
            "{place:?}: {}",
            failed.text()
        );
        assert_eq!(failed.probe.engine_calls, engine);
        // The relocated original and the replacement both survive, unchanged.
        assert_eq!(identity(&aside(&path)), original);
        // Every entry of the moved directory, its checkpoint payload included, is as it was.
        assert_eq!(tree(&aside(&path)), before);
        assert_eq!(before.1.is_some(), has_child);
        assert_eq!(Some(identity(&path)), replacement);
        assert_ne!(identity(&path), original);
        assert!(names(&path).is_empty());
    }
}

#[test]
fn a_vanished_staging_directory_is_unknown_and_nothing_is_removed() {
    for (place, engine, has_child) in PLACES {
        let (_work, failed, _, before) = displaced("routes-vanished", place, false);
        let (path, original) = failed.staging.clone().unwrap();
        let unknown = format!("state of {} unknown", path.display());
        assert!(
            failed.text().contains(&unknown),
            "{place:?}: {}",
            failed.text()
        );
        assert_eq!(failed.probe.engine_calls, engine);
        assert!(!path.exists());
        assert_eq!(identity(&aside(&path)), original);
        // Every entry of the moved directory, its checkpoint payload included, is as it was.
        assert_eq!(tree(&aside(&path)), before);
        assert_eq!(before.1.is_some(), has_child);
    }
}

/// A probe that fails publication steps for which `fails` says so.
fn publication(fails: impl Fn(PublicationStep) -> bool + Send + 'static) -> BackupProbe {
    BackupProbe {
        at_publication: Some(Box::new(move |step, _| match fails(step) {
            true => Err(StorageError::Io(format!("injected failure at {step:?}"))),
            false => Ok(()),
        })),
        ..Default::default()
    }
}

#[test]
fn a_failing_rename_leaves_no_destination_and_no_staging() {
    let fixture = fixture("routes-rename");
    let failed = fixture.fails(publication(|step| step == PublicationStep::Rename), CLEAN);
    assert!(failed.text().contains("Rename"), "{}", failed.text());
}

#[test]
fn a_destination_made_by_someone_else_is_preserved_with_its_identity_and_bytes() {
    let fixture = fixture("routes-independent");
    let destination = fixture.destination();
    let made = slot::<(u64, u64)>();
    let record = Arc::clone(&made);
    let target = destination.clone();
    let mut probe = publication(|_| false);
    let mut inner = probe.at_publication.take().unwrap();
    probe.at_publication = Some(Box::new(move |step, path| {
        if step == PublicationStep::Rename {
            std::fs::create_dir(&target).unwrap();
            std::fs::write(target.join("theirs"), b"theirs").unwrap();
            *record.lock().unwrap() = Some(identity(&target));
        }
        inner(step, path)
    }));
    let leave = Expect {
        leave: true,
        ..CLEAN
    };
    fixture.fails(probe, leave);
    assert_eq!(names(&destination), ["theirs"]);
    assert_eq!(
        std::fs::read(destination.join("theirs")).unwrap(),
        b"theirs"
    );
    assert_eq!(Some(identity(&destination)), made.lock().unwrap().take());
}

#[test]
fn a_failing_parent_flush_rolls_the_destination_back() {
    let fixture = fixture("routes-parent-flush");
    let failed = fixture.fails(
        publication(|step| step == PublicationStep::ParentFlush),
        CLEAN,
    );
    assert!(failed.text().contains("ParentFlush"), "{}", failed.text());
}

#[test]
fn a_rollback_that_cannot_remove_keeps_the_attempts_lock_where_it_names_it() {
    let fixture = fixture("routes-removal-fails");
    let (inode, removals) = (slot::<(u64, u64)>(), Arc::new(Mutex::new(0u32)));
    let recorded = Arc::clone(&inode);
    let mut probe = publication(|step| step == PublicationStep::ParentFlush);
    let mut flush = probe.at_publication.take().unwrap();
    probe.at_publication = Some(Box::new(move |step, path| {
        if step == PublicationStep::Removal {
            *removals.lock().unwrap() += 1;
            if *removals.lock().unwrap() == 1 {
                return Err(StorageError::Io("injected failure at Removal".to_owned()));
            }
        }
        flush(step, path)
    }));
    probe.after_attempt_created = Some(Box::new(move |staging| {
        *recorded.lock().unwrap() = Some(identity(&staging.join("LOCK")));
    }));
    let failed = fixture.fails(probe, left(0, 1));
    let kept = entries(&fixture.work.root, ".grax-destroy-").pop().unwrap();
    assert!(
        failed.text().contains(&kept.display().to_string()),
        "{}",
        failed.text()
    );
    let lock = kept.join("database-root").join("LOCK");
    assert_eq!(Some(identity(&lock)), inode.lock().unwrap().take());
    assert!(
        lockable(fixture.work.authority(), &lock),
        "a process can lock the retained file"
    );
}

#[test]
fn a_rollback_whose_rename_fails_leaves_the_destination_complete() {
    let fixture = fixture("routes-rollback-rename");
    let rows = fixture.database.store_rows_for_test().unwrap();
    let probe = publication(|step| {
        matches!(
            step,
            PublicationStep::ParentFlush | PublicationStep::QuarantineRename
        )
    });
    let leave = Expect {
        leave: true,
        ..CLEAN
    };
    let failed = fixture.fails(probe, leave);
    assert!(
        failed.text().contains("QuarantineRename"),
        "{}",
        failed.text()
    );
    let copy = Database::open(fixture.destination()).unwrap();
    assert_eq!(copy.store_rows_for_test().unwrap(), rows);
}

/// Restores every directory under the path to a mode the sandbox can remove, even if a test fails.
struct Unlock(PathBuf);

impl Drop for Unlock {
    fn drop(&mut self) {
        fn walk(path: &Path) {
            if std::fs::symlink_metadata(path).is_ok_and(|status| status.is_dir()) {
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
                for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
                    walk(&entry.path());
                }
            }
        }
        walk(&self.0);
    }
}

#[test]
fn a_cleanup_that_fails_after_the_primary_failure_names_what_it_left() {
    let fixture = fixture("routes-cleanup");
    let _unlock = Unlock(fixture.work.root.clone());
    let mut probe = BackupProbe {
        expire_at: Some(BackupStep::Flush),
        ..Default::default()
    };
    probe.before_cleanup = Some(Box::new(|staging| {
        let locked = staging.join("locked");
        std::fs::create_dir(&locked).unwrap();
        std::fs::write(locked.join("file"), b"x").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
    }));
    let failed = fixture.fails(probe, left(0, 1));
    let kept = entries(&fixture.work.root, ".grax-destroy-").pop().unwrap();
    let text = failed.text();
    assert!(
        text.contains("cleanup also failed") && text.contains("deadline"),
        "{text}"
    );
    assert!(text.contains(&kept.display().to_string()), "{text}");
    assert!(kept
        .join("database-root")
        .join("locked")
        .join("file")
        .exists());
}

/// Parks the backup at `step` after `inside` ran there, runs `check` on this thread while its
/// locks are held, then lets it finish; the common checks follow the successful call.
fn contended(
    tag: &str,
    step: BackupStep,
    mut inside: impl FnMut(&Path) + Send + 'static,
    check: impl Fn(&Path, &Fixture),
) {
    let fixture = fixture(tag);
    let (parked_tx, parked) = channel();
    let (go_tx, go) = channel::<()>();
    let root = fixture.work.root.clone();
    let mut probe = BackupProbe {
        at_step: Some(StepHook::new(move |passed| {
            if passed == step {
                let staging = staging_in(&root);
                inside(&staging);
                parked_tx.send(staging).unwrap();
                go.recv_timeout(BOUND).expect("the test never let go");
            }
        })),
        ..Default::default()
    };
    let baseline = Baseline::capture(&fixture.database);
    std::thread::scope(|scope| {
        let backing = scope.spawn(|| {
            fixture.database.backup_probed(
                fixture.destination(),
                BackupLimits::default(),
                &mut probe,
            )
        });
        let staging = parked.recv_timeout(BOUND).expect("the backup never parked");
        check(&staging, &fixture);
        go_tx.send(()).unwrap();
        backing.join().unwrap().unwrap();
    });
    assert_eq!(fixture.work.names(), ["backup", "source"]);
    destroy_database(fixture.destination()).unwrap();
    assert_eq!(fixture.work.names(), ["source"]);
    baseline.assert_untouched(&fixture.database, &fixture.work);
}

#[test]
fn contenders_are_refused_while_the_child_is_locked() {
    contended(
        "routes-child-locked",
        BackupStep::ChildLocked,
        |staging| {
            for name in ["checkpoint", "checkpoint.tmp"] {
                busy(Database::open(staging.join(name)));
                busy(destroy_database(staging.join(name)));
            }
        },
        |staging, fixture| {
            let child = staging.join("checkpoint");
            let authority = fixture.work.authority();
            let outcome = contender::run_contender_at(authority, CONTENDER, false, Some(&child));
            assert_eq!(outcome, Outcome::Busy);
        },
    );
}

#[test]
fn contenders_are_refused_while_a_complete_staging_store_waits_to_be_published() {
    contended(
        "routes-publish",
        BackupStep::Publish,
        |staging| busy(Database::open(staging)),
        |staging, fixture| {
            let authority = fixture.work.authority();
            let outcome = contender::run_contender_at(authority, CONTENDER, false, Some(staging));
            assert_eq!(outcome, Outcome::Busy);
        },
    );
}

#[test]
fn a_hook_that_changes_the_child_after_validation_keeps_staging_and_moves_nothing() {
    let fixture = fixture("routes-revalidate");
    let probe = at(BackupStep::BeforeHide, &fixture.work.root, |staging| {
        std::fs::remove_file(staging.join("checkpoint").join("LOCK")).unwrap();
    });
    let failed = fixture.fails(probe, left(1, 0));
    failed.assert_retained();
    // Nothing of the payload had moved up: the child still holds `CURRENT`.
    assert_eq!(names(failed.staging()), ["LOCK", "checkpoint"]);
    assert!(names(&failed.staging().join("checkpoint")).contains(&"CURRENT".to_owned()));
}

#[test]
fn a_checkpoint_name_put_back_before_cleanup_keeps_staging() {
    let fixture = fixture("routes-put-back");
    let mut probe = BackupProbe {
        expire_at: Some(BackupStep::Flush),
        ..Default::default()
    };
    probe.before_cleanup = Some(Box::new(|staging| {
        std::fs::create_dir(staging.join("checkpoint")).unwrap();
    }));
    let failed = fixture.fails(probe, left(1, 0));
    failed.assert_retained();
    assert!(names(failed.staging()).contains(&"checkpoint".to_owned()));
}
