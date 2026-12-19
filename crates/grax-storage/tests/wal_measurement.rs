#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use grax_storage::{database_physical_bytes, Database, MeasurementAvailability};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// `None` when `result` failed because a file vanished: the observation is then unstable. Any other
/// failure is a test failure.
fn present<T>(result: std::io::Result<T>) -> Option<T> {
    result
        .map_err(|error| assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}"))
        .ok()
}

/// The `(name, length)` of every top-level regular `<digits>.log` file of `store`, written
/// independently of the production filter. `None` when an entry vanishes while it is listed.
fn wal_inventory(store: &Path) -> Option<Vec<(String, u64)>> {
    let mut files = Vec::new();
    for entry in present(std::fs::read_dir(store))? {
        let entry = present(entry)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let digits = name.strip_suffix(".log").unwrap_or("");
        if !digits.is_empty()
            && digits.bytes().all(|byte| byte.is_ascii_digit())
            && digits.parse::<u64>().is_ok()
        {
            let metadata = present(entry.metadata())?;
            if metadata.is_file() {
                files.push((name, metadata.len()));
            }
        }
    }
    files.sort();
    Some(files)
}

/// Asserts that the reported log bytes equal the log files present, measured between two equal
/// inventories. A changed inventory or a vanished file is an unstable observation and is retried; a
/// stable mismatch fails at once, and so does an inventory that never stabilises. Returns the
/// summed length, which may be zero.
fn assert_wal_matches_files(database: &Database, store: &Path) -> u64 {
    for _ in 0..20 {
        let Some(before) = wal_inventory(store) else {
            std::thread::sleep(Duration::from_millis(10));
            continue;
        };
        let measured = database.lifecycle_measurements().unwrap().wal_bytes;
        if wal_inventory(store).as_ref() != Some(&before) {
            std::thread::sleep(Duration::from_millis(10));
            continue;
        }
        let sum = before.iter().map(|(_, len)| len).sum();
        assert_eq!(measured, MeasurementAvailability::Available(sum));
        return sum;
    }
    panic!(
        "the log file inventory of {} never stabilised",
        store.display()
    );
}

fn commit_one_node(database: &Database) {
    database.create_node(Vec::new(), BTreeMap::new()).unwrap();
}

#[test]
fn wal_bytes_are_positive_after_a_write_and_equal_the_top_level_log_files_of_a_quiet_store() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wal-quiet").unwrap());
    let store = authority.path().unwrap();
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    commit_one_node(owned.handle());

    assert!(assert_wal_matches_files(owned.handle(), &store) > 0);

    // A flush may replace the written log with an empty one, so zero is a legal quiet figure.
    owned.handle_mut().maintain().unwrap();
    assert_wal_matches_files(owned.handle(), &store);

    owned.close().unwrap();
}

/// Removes an unrecognised file the engine leaves behind, so destroying the store can succeed even
/// when the test fails part way.
struct RemoveOnDrop(PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Asserts that the engine log, at least one rotated predecessor and the stray file are all nonempty.
fn assert_excluded_files_are_nonempty(store: &Path) {
    let length = |name: &str| std::fs::metadata(store.join(name)).unwrap().len();
    assert!(length("LOG") > 0);
    assert_eq!(length("notes.log"), 1000);
    let old: Vec<u64> = std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("LOG.old."))
        .map(|entry| entry.metadata().unwrap().len())
        .collect();
    assert!(!old.is_empty() && old.iter().all(|len| *len > 0), "{old:?}");
}

#[test]
fn names_outside_the_log_grammar_are_not_counted() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wal-excluded").unwrap());
    let store = authority.path().unwrap();
    let first = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    commit_one_node(first.handle());
    // Dropping the handle keeps the cleanup authority, and reopening makes the engine rotate
    // `LOG` into `LOG.old.*`.
    drop(first);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let _stray = RemoveOnDrop(store.join("notes.log"));
    std::fs::write(store.join("notes.log"), vec![b'x'; 1000]).unwrap();

    assert_excluded_files_are_nonempty(&store);
    assert_wal_matches_files(owned.handle(), &store);
    assert_excluded_files_are_nonempty(&store);

    // `close` destroys the store, and the engine leaves unrecognised files behind.
    std::fs::remove_file(store.join("notes.log")).unwrap();
    owned.close().unwrap();
}

/// The subprocess rig needs a Unix shell and descriptor limits.
#[cfg(unix)]
mod depth_rig {
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::{Command, ExitStatus, Stdio};
    use std::time::{Duration, Instant};

    use grax_storage::{database_physical_bytes, Database, MeasurementAvailability, StorageError};
    use grax_testkit::{
        OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
        TemporaryDatabaseTarget, TemporaryProcessWaitTimeoutError, TerminatedTemporaryProcess,
    };

    use super::commit_one_node;

    /// The deepest fixture the cleanup ever walks: one level past the refused depth.
    const MAX_FIXTURE_LEVELS: usize = 257;
    const DONE_TOKEN: &[u8] = b"depth-checks-passed";
    const TIMED_OUT: &str = "the child timed out";
    const DEPTH_TEXT: &str = "database measurement depth bound exceeded";

    fn nested_path(store: &Path, levels: usize) -> PathBuf {
        let mut path = store.to_path_buf();
        for _ in 0..levels {
            path.push("d");
        }
        path
    }

    fn remove_nested_levels(store: &Path) -> std::io::Result<()> {
        for levels in (1..=MAX_FIXTURE_LEVELS).rev() {
            match std::fs::remove_dir(nested_path(store, levels)) {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn assert_wal_available(database: &Database) {
        let measured = database.lifecycle_measurements().unwrap();
        assert!(matches!(
            measured.wal_bytes,
            MeasurementAvailability::Available(_)
        ));
    }

    /// The child: opens the store, which the parent has put under a raised descriptor limit, and checks
    /// that nesting up to the depth bound measures while one level more is refused. It writes the
    /// completion marker last. Without the environment variable it is a trivial pass, so the parent
    /// never trusts an exit status alone.
    #[test]
    fn depth_bound_child_entrypoint() {
        let Ok(store) = std::env::var("GRAX_DEPTH_STORE") else {
            return;
        };
        let store = PathBuf::from(store);
        let limit = Command::new("sh")
            .args(["-c", "ulimit -Sn"])
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&limit.stdout).trim(), "1100");

        let database = Database::open(&store).unwrap();
        for levels in 1..=256 {
            std::fs::create_dir(nested_path(&store, levels)).unwrap();
        }
        if std::env::var("GRAX_DEPTH_HOLD").is_ok() {
            std::fs::write(store.with_extension("built"), b"1").unwrap();
            std::thread::sleep(Duration::from_secs(60));
            return;
        }
        assert_wal_available(&database);
        database_physical_bytes(&store).unwrap();

        std::fs::create_dir(nested_path(&store, 257)).unwrap();
        for result in [
            database.lifecycle_measurements().map(|_| ()),
            database_physical_bytes(&store).map(|_| ()),
        ] {
            assert!(matches!(&result, Err(StorageError::Io(text)) if text.contains(DEPTH_TEXT)));
        }

        remove_nested_levels(&store).unwrap();
        assert_wal_available(&database);
        database_physical_bytes(&store).unwrap();
        drop(database);
        std::fs::write(store.with_extension("done"), DONE_TOKEN).unwrap();
    }

    /// A store, the child process working on it and everything the parent must remove afterwards. The
    /// parent owns the cleanup on every route, including a panic, in a fixed order: the child is
    /// terminated and reaped, nested directories are removed one level at a time, the process lease is
    /// released, the marker files go, and only then is the store destroyed.
    struct DepthFixture {
        authority: TemporaryCleanupAuthority,
        store: PathBuf,
        running: Option<RunningTemporaryProcess>,
        terminated: Option<TerminatedTemporaryProcess>,
        done: bool,
    }

    impl DepthFixture {
        fn start(hold: bool) -> Self {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("wal-depth").unwrap(),
            );
            let store = authority.path().unwrap();
            let created =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            commit_one_node(created.handle());
            drop(created);

            let exe = std::env::current_exe().unwrap();
            let report = store.with_extension("limit");
            // The soft limit is set alone, so a hard limit that forbids it is reported, not skipped.
            let script = "ulimit -Sn 1100 2>/dev/null || { ulimit -Hn > \"$1\"; exit 77; }; \
                      exec \"$0\" --exact depth_rig::depth_bound_child_entrypoint --nocapture --test-threads=1";
            let running = RunningTemporaryProcess::spawn(&authority, |path| {
                let mut command = Command::new("sh");
                command.args(["-c", script]).arg(exe).arg(&report);
                command.env("GRAX_DEPTH_STORE", path);
                if hold {
                    command.env("GRAX_DEPTH_HOLD", "1");
                }
                command.stdout(Stdio::null()).stderr(Stdio::null()).spawn()
            })
            .unwrap();
            Self {
                authority,
                store,
                running: Some(running),
                terminated: None,
                done: false,
            }
        }

        /// Waits for the child. A timeout is a failure whatever the child does while being terminated,
        /// and a failed wait is reported as itself; the running process is kept in both cases.
        fn wait(&mut self, timeout: Duration) -> Result<ExitStatus, String> {
            let running = self
                .running
                .take()
                .expect("the child was already collected");
            match running.wait_timeout(timeout) {
                Ok(terminated) => {
                    let status = terminated.status();
                    self.terminated = Some(terminated);
                    Ok(status)
                }
                Err(TemporaryProcessWaitTimeoutError::TimedOut(running)) => {
                    self.running = Some(running);
                    Err(TIMED_OUT.to_owned())
                }
                Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                    let message = format!("waiting for the child failed: {}", error.source());
                    self.running = Some(error.into_running());
                    Err(message)
                }
            }
        }

        fn run(&mut self, timeout: Duration) -> Result<(), String> {
            let status = self.wait(timeout)?;
            if status.code() == Some(77) {
                let hard = std::fs::read_to_string(self.store.with_extension("limit"));
                return Err(format!(
                    "the descriptor limit could not be raised, hard limit {hard:?}"
                ));
            }
            let marker = std::fs::read(self.store.with_extension("done")).unwrap_or_default();
            if status.success() && marker == DONE_TOKEN {
                Ok(())
            } else {
                Err(format!("the child failed: {status:?}, marker {marker:?}"))
            }
        }

        /// Retryable: the process handle and the cleanup authority stay in the fixture until every
        /// step has succeeded, so a failed step never lets the testkit fall back to destroying the store.
        fn teardown(&mut self) -> Result<(), String> {
            if self.done {
                return Ok(());
            }
            if let Some(running) = self.running.take() {
                match running.kill_and_wait() {
                    Ok(terminated) => self.terminated = Some(terminated),
                    Err(error) => {
                        let message = format!("the child was not confirmed terminated: {error}");
                        self.running = Some(error.into_running());
                        return Err(message);
                    }
                }
            }
            remove_nested_levels(&self.store).map_err(|error| error.to_string())?;
            if let Some(terminated) = self.terminated.take() {
                drop(terminated.into_authority());
            }
            for extension in ["done", "built", "limit"] {
                match std::fs::remove_file(self.store.with_extension(extension)) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(format!("removing the {extension} marker: {error}")),
                }
            }
            self.authority
                .checked_cleanup()
                .map_err(|error| error.to_string())?;
            self.done = true;
            Ok(())
        }
    }

    impl Drop for DepthFixture {
        fn drop(&mut self) {
            if let Err(error) = self.teardown() {
                // A leaked authority clone keeps the testkit fallback from destroying the store
                // before the nested directories and markers are gone. It is retained first, and
                // the diagnostic cannot panic.
                std::mem::forget(self.authority.clone());
                let _ = writeln!(
                    std::io::stderr(),
                    "fixture left behind at {}: {error}",
                    self.store.display()
                );
            }
        }
    }

    #[test]
    fn the_public_depth_bound_is_enforced_by_both_measurements() {
        let mut fixture = DepthFixture::start(false);
        let result = fixture.run(Duration::from_secs(60));
        let cleaned = fixture.teardown();
        result.unwrap();
        cleaned.unwrap();
    }

    #[test]
    fn a_timed_out_child_is_a_failure_and_its_fixture_is_still_removed() {
        let mut fixture = DepthFixture::start(true);
        let built = fixture.store.with_extension("built");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !built.exists() {
            assert!(
                Instant::now() < deadline,
                "the child never built the nested levels"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(nested_path(&fixture.store, 256).is_dir());

        let result = fixture.run(Duration::from_millis(100));
        assert_eq!(result, Err(TIMED_OUT.to_owned()));
        let store = fixture.store.clone();
        fixture.teardown().unwrap();
        assert!(!store.exists() && !built.exists());
    }
}

/// Creates and removes an unrecognised file in the store until stopped. Stopping and joining
/// happen on every exit route, before the database is cleaned up.
struct Worker {
    stop: Arc<AtomicBool>,
    cycles: Arc<AtomicUsize>,
    handle: Option<std::thread::JoinHandle<()>>,
    part: PathBuf,
    authority: TemporaryCleanupAuthority,
}

impl Worker {
    fn start(part: PathBuf, authority: TemporaryCleanupAuthority) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let cycles = Arc::new(AtomicUsize::new(0));
        let handle = {
            let (stop, cycles, part) = (stop.clone(), cycles.clone(), part.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    std::fs::write(&part, vec![0u8; 4096]).unwrap();
                    std::fs::remove_file(&part).unwrap();
                    cycles.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(1));
                }
            })
        };
        Self {
            stop,
            cycles,
            handle: Some(handle),
            part,
            authority,
        }
    }

    /// Stops and joins the worker and removes any leftover file, then reports a worker panic or an
    /// unexpected removal error. Idempotent, so the drop guard can retry it while unwinding.
    fn finish(&mut self) -> Result<(), String> {
        self.stop.store(true, Ordering::SeqCst);
        let joined = self.handle.take().map_or(Ok(()), |handle| handle.join());
        let removed = match std::fs::remove_file(&self.part) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.to_string()),
            _ => Ok(()),
        };
        joined.map_err(|_| "the worker panicked".to_owned())?;
        removed
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // A panicked worker with the file gone still allows ordinary cleanup; a file not confirmed
        // absent (`NotFound`) keeps an authority clone alive so the store is not destroyed around it.
        let _ = self.finish();
        let absent = matches!(
            std::fs::symlink_metadata(&self.part),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        );
        if !absent {
            std::mem::forget(self.authority.clone());
            let _ = writeln!(
                std::io::stderr(),
                "turnover file left behind at {}",
                self.part.display()
            );
        }
    }
}

#[test]
fn measurement_succeeds_under_turnover_of_unrecognised_files() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wal-turnover").unwrap());
    let store = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    commit_one_node(owned.handle());

    let base_physical = (0..20)
        .find_map(|_| {
            let first = database_physical_bytes(&store).unwrap();
            (first == database_physical_bytes(&store).unwrap()).then_some(first)
        })
        .expect("the store never became quiet");
    let base_wal = assert_wal_matches_files(owned.handle(), &store);

    let mut worker = Worker::start(store.join("turnover.part"), authority.clone());
    let started = Instant::now();
    while worker.cycles.load(Ordering::SeqCst) == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the worker never started"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let first_cycle = worker.cycles.load(Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut calls = 0;
    while calls < 200 || worker.cycles.load(Ordering::SeqCst) < first_cycle + 20 {
        assert!(
            Instant::now() < deadline,
            "too few turnover cycles during measurement"
        );
        let measured = owned.handle().lifecycle_measurements().unwrap();
        assert_eq!(
            measured.wal_bytes,
            MeasurementAvailability::Available(base_wal)
        );
        let physical = database_physical_bytes(&store).unwrap();
        for bytes in [measured.physical_bytes, physical] {
            assert!(
                (base_physical..=base_physical + 4096).contains(&bytes),
                "{bytes}"
            );
        }
        calls += 1;
    }
    // The bound holds whatever the last iteration achieved: a final one that ended late fails.
    assert!(
        Instant::now() <= deadline,
        "the turnover measurement ended after its bound"
    );

    let finished = worker.finish();
    let after = database_physical_bytes(&store).unwrap();
    finished.expect("worker cleanup failed");
    owned.close().unwrap();
    assert_eq!(after, base_physical);
}
