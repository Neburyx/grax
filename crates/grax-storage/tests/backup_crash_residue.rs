//! A process killed at a fixed point of a backup leaves the residue its point implies. These are
//! observations of a killed process, not claims about power loss. Platforms with anchored copy
//! only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
mod commit_matrix;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use backup_support::{names, quiet_source};
use commit_matrix::process::{
    assert_killed, publish, publish_baseline, read_baseline, read_published, spawn_child, BOUND,
};
use grax_storage::{
    destroy_database, BackupLimits, BackupProbe, BackupStep, Database, StepHook, StorageError,
};
use grax_testkit::{
    TemporaryCleanupAuthority, TemporaryDatabaseTarget, TemporaryProcessWaitTimeoutError,
};

const ENTRY: &str = "backup_crash_child_entrypoint";
const HELD: &str = "held";
const KILL_BOUND: Duration = Duration::from_secs(120);
const EXIT_NOT_REACHED: i32 = 3;
const EXIT_NOT_KILLED: i32 = 4;
const POINTS: [(&str, BackupStep); 4] = [
    ("child-locked", BackupStep::ChildLocked),
    ("after-hide", BackupStep::AfterHide),
    ("moved-up", BackupStep::MovedUp),
    ("after-rename", BackupStep::AfterRename),
];

/// With `GRAX_CRASH_SCENARIO` set to a point name this is the child: it backs up a store and
/// parks at that point until it is killed. Otherwise it passes without doing anything.
#[test]
fn backup_crash_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let root = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let target = POINTS.iter().find(|(name, _)| *name == scenario).unwrap().1;
    std::fs::create_dir(&root).unwrap();
    let source = root.join("source");
    let database = quiet_source(&source);
    publish_baseline(&source, &database);
    let marked = source.clone();
    let mut probe = BackupProbe {
        at_step: Some(StepHook::new(move |step| {
            if step == target {
                publish(&marked, HELD, b"");
                let start = Instant::now();
                while start.elapsed() < KILL_BOUND {
                    std::thread::sleep(Duration::from_millis(10));
                }
                std::process::exit(EXIT_NOT_KILLED);
            }
        })),
        ..Default::default()
    };
    let _ = database.backup_probed(root.join("backup"), BackupLimits::default(), &mut probe);
    std::process::exit(EXIT_NOT_REACHED);
}

/// The sandbox of one child, made before it is spawned and removed on every exit once the child
/// is known to be dead. When its termination is not confirmed nothing is removed.
struct Sandbox {
    authority: TemporaryCleanupAuthority,
    root: PathBuf,
    child_dead: bool,
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        if self.child_dead {
            let _ = std::fs::remove_dir_all(&self.root);
            let _ = self.authority.checked_cleanup();
        }
    }
}

fn kill_at(point: &str) -> Sandbox {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("backup-crash").unwrap());
    let root = authority.path().unwrap();
    let mut sandbox = Sandbox {
        authority,
        root,
        child_dead: false,
    };
    let mut running = spawn_child(&sandbox.authority, ENTRY, point);
    let marker = sandbox.root.join("source");
    // The sandbox is removed only when a confirmed termination was obtained; any other result
    // of a wait leaves it in place.
    let give_up = Instant::now() + BOUND;
    while read_published(&marker, HELD).is_none() {
        if Instant::now() >= give_up {
            let _terminated = running
                .kill_and_wait()
                .expect("the child must be terminated");
            sandbox.child_dead = true;
            panic!("the child did not publish {HELD} within {BOUND:?}");
        }
        match running.wait_timeout(Duration::from_millis(20)) {
            Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => running = still,
            Ok(ended) => {
                sandbox.child_dead = true;
                panic!("the child ended before {HELD}: {:?}", ended.status());
            }
            Err(other) => panic!("waiting for the child failed: {other:?}"),
        }
    }
    let terminated = running
        .kill_and_wait()
        .expect("the child must be terminated");
    sandbox.child_dead = true;
    assert_killed(terminated.status());
    sandbox
}

/// The one staging directory beside the source, if any.
fn staging(root: &Path) -> Option<PathBuf> {
    let found: Vec<_> = names(root)
        .into_iter()
        .filter(|name| name.starts_with(".grax-copy-dir-"))
        .collect();
    assert!(found.len() <= 1, "{found:?}");
    found.first().map(|name| root.join(name))
}

/// Opens `store`, which must be a complete store holding the baseline rows.
fn assert_complete(store: &Path, root: &Path) {
    let opened = Database::open(store).unwrap();
    assert_eq!(
        opened.store_rows_for_test().unwrap(),
        read_baseline(&root.join("source"))
    );
    opened.verify_consistency_for_test().unwrap();
}

/// Opening `store` is refused and leaves the names in its directory as they were (their
/// contents are not compared).
fn assert_refused(store: &Path) {
    let before = names(store);
    let error = Database::open(store).err();
    assert!(
        matches!(&error, Some(StorageError::Io(text)) if text.starts_with("not a Grax column-family store")),
        "expected an incomplete store to be refused, got {error:?}"
    );
    assert_eq!(names(store), before);
}

/// The source, reopened after its process died, takes a fresh backup to `destination`.
fn assert_backup_reuses(root: &Path, destination: &Path) {
    let source = Database::open(root.join("source")).unwrap();
    source.backup(destination).unwrap();
    assert_complete(destination, root);
}

#[test]
fn a_kill_with_the_child_locked_leaves_an_openable_child_and_a_refused_staging() {
    let sandbox = kill_at("child-locked");
    let staging = staging(&sandbox.root).expect("the staging directory");
    let child = staging.join("checkpoint");
    assert!(!names(&staging).contains(&"CURRENT".to_owned()));
    // The child still holds `CURRENT` and the lock file the backup made, before it is opened.
    assert!(names(&child).contains(&"CURRENT".to_owned()));
    assert!(names(&child).contains(&"LOCK".to_owned()));
    assert_refused(&staging);
    assert_complete(&child, &sandbox.root);
    std::fs::remove_dir_all(&staging).unwrap();
    assert_backup_reuses(&sandbox.root, &sandbox.root.join("backup"));
}

#[test]
fn a_kill_after_current_is_hidden_leaves_a_refused_staging() {
    let sandbox = kill_at("after-hide");
    let staging = staging(&sandbox.root).expect("the staging directory");
    let child = staging.join("checkpoint");
    for directory in [&staging, &child] {
        assert!(!names(directory).contains(&"CURRENT".to_owned()));
    }
    assert!(names(&child).contains(&"CURRENT.pending".to_owned()));
    assert_refused(&staging);
    assert_refused(&child);
    std::fs::remove_dir_all(&staging).unwrap();
    drop(Database::create(sandbox.root.join("backup")).unwrap());
}

#[test]
fn a_kill_after_the_payload_moved_up_leaves_a_complete_staging_store() {
    let sandbox = kill_at("moved-up");
    let staging = staging(&sandbox.root).expect("the staging directory");
    let held = names(&staging);
    assert!(held.contains(&"CURRENT".to_owned()), "{held:?}");
    assert!(
        !held.iter().any(|name| name.starts_with("checkpoint")),
        "{held:?}"
    );
    assert_complete(&staging, &sandbox.root);
    std::fs::remove_dir_all(&staging).unwrap();
    drop(Database::create(sandbox.root.join("backup")).unwrap());
}

#[test]
fn a_kill_after_the_rename_leaves_a_complete_destination() {
    let sandbox = kill_at("after-rename");
    let destination = sandbox.root.join("backup");
    assert!(staging(&sandbox.root).is_none());
    assert_complete(&destination, &sandbox.root);
    destroy_database(&destination).unwrap();
    assert_backup_reuses(&sandbox.root, &destination);
}
