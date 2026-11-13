//! Multiprocess ownership gate (phase-1, durability.md §4). A **genuine second process** holding the
//! database makes our `open` report [`StorageError::DatabaseBusy`] — the same error a same-process
//! second open gets from the advisory `PathLock` (the selected redb implementation's own
//! cross-process inode lock is mapped to the uniform busy contract). The symlink-alias case is
//! checked cross-process too (canonicalization resolves the alias to the same inode).
#![cfg(unix)]

use grax_storage::{Database, StorageError};
use grax_testkit::{
    OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget,
};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// `Result<Database, _>::unwrap_err` is unavailable (`Database` has no `Debug`); extract the error.
fn open_err(r: Result<Database, StorageError>) -> StorageError {
    match r {
        Ok(_) => panic!("expected open to fail"),
        Err(e) => e,
    }
}

/// The child: opens `GRAX_HOLD_DB`, signals readiness, and holds it open until a `.stop` marker
/// appears (or a safety timeout). Run without the env var it is a trivial pass.
#[test]
fn hold_db_child_entrypoint() {
    let Ok(path) = std::env::var("GRAX_HOLD_DB") else {
        return;
    };
    let path = PathBuf::from(path);
    let _db = Database::open(&path).expect("child failed to open database");
    std::fs::write(path.with_extension("ready"), b"1").unwrap();

    let stop = path.with_extension("stop");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if stop.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // `_db` drops here, releasing the lock.
    std::process::exit(0);
}

fn spawn_hold_child(authority: &TemporaryCleanupAuthority) -> RunningTemporaryProcess {
    let exe = std::env::current_exe().expect("current_exe");
    RunningTemporaryProcess::spawn(authority, |path| {
        Command::new(exe)
            .args([
                "--exact",
                "hold_db_child_entrypoint",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("GRAX_HOLD_DB", path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    })
    .expect("spawn hold child")
}

fn wait_for(marker: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if marker.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {}", marker.display());
}

#[test]
fn second_process_and_symlink_alias_get_database_busy() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("hold").unwrap());
    let path = authority.path().unwrap();
    // Create then close so the file exists and is unlocked before the child takes it.
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        drop(owned);
    }
    let ready = path.with_extension("ready");
    let stop = path.with_extension("stop");
    let alias = path.with_extension("alias");
    for p in [&ready, &stop, &alias] {
        let _ = std::fs::remove_file(p);
    }

    let running = spawn_hold_child(&authority);
    wait_for(&ready, Duration::from_secs(10)); // child now holds (and has locked) the database

    // A genuine second process holds it → our open surfaces DatabaseBusy.
    let err = open_err(Database::open(&path));
    assert!(
        matches!(err, StorageError::DatabaseBusy { .. }),
        "cross-process second open must be DatabaseBusy, got {err:?}"
    );

    // A symlink alias resolves to the same inode → also DatabaseBusy cross-process.
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    let err2 = open_err(Database::open(&alias));
    assert!(
        matches!(err2, StorageError::DatabaseBusy { .. }),
        "cross-process open via a symlink alias must be DatabaseBusy, got {err2:?}"
    );

    // Release the child and confirm it exited cleanly.
    std::fs::write(&stop, b"1").unwrap();
    let terminated = running.wait().unwrap();
    assert!(
        terminated.status().success(),
        "hold child exited abnormally: {:?}",
        terminated.status()
    );
    let authority = terminated.into_authority();

    // Once the holder is gone, the path is openable again.
    for p in [&ready, &stop, &alias] {
        let _ = std::fs::remove_file(p);
    }
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path));
    assert!(reopened.is_ok(), "path must be free after the holder exits");
    reopened.unwrap().close().unwrap();
}
