//! Shared by the backup tests: a sandbox directory, a populated source store that has been
//! compacted into table files, and readers of the rows a store holds. Unix only.
// Each test crate that includes this module uses only some of what it offers.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use std::os::unix::fs::MetadataExt;
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, Deadline, PropKeyId, RelTypeId, Value};
use grax_storage::tables::M_UUID;
use grax_storage::{BackupProbe, Database, SnapshotRead, StorageError, TraversalScanProduct};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    TemporaryProcessWaitTimeoutError,
};

// The child-process helpers of the contention tests live in this crate's shared module so every
// backup test binary offers the same entry points.
#[path = "../contender/mod.rs"]
pub mod contender;

/// The entry point a contender child is started through.
pub const CONTENDER: &str = "backup_support::contender_child_entrypoint";
/// How long a child process or a wait for the lane may take before the test fails.
pub const BOUND: Duration = Duration::from_secs(30);
const ACQUIRED: i32 = 30;
const REFUSED: i32 = 31;

#[test]
pub fn contender_child_entrypoint() {
    contender::child_body();
}

/// A child process that takes the POSIX lock on an existing file (it never creates it) and exits
/// at once with a code for the result, or, given a stop marker, keeps the lock until the marker
/// appears. Does nothing in an ordinary run.
#[test]
pub fn locker_child_entrypoint() {
    let Some(file) = std::env::var_os("GRAX_LOCKER_FILE") else {
        return;
    };
    let lock = std::fs::OpenOptions::new().append(true).open(file).unwrap();
    let taken = rustix::fs::fcntl_lock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive);
    let Some(stop) = std::env::var_os("GRAX_LOCKER_STOP") else {
        // Only real contention is a refusal; any other error ends the child unclassified.
        std::process::exit(match taken {
            Ok(()) => ACQUIRED,
            Err(rustix::io::Errno::AGAIN | rustix::io::Errno::ACCESS) => REFUSED,
            Err(error) => panic!("the lock failed: {error}"),
        });
    };
    taken.unwrap();
    std::fs::write(std::env::var_os("GRAX_LOCKER_READY").unwrap(), b"").unwrap();
    let (stop, started) = (PathBuf::from(stop), Instant::now());
    while !stop.exists() && started.elapsed() < BOUND {
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A directory that holds one test's stores and is removed with it.
pub struct Workspace {
    authority: TemporaryCleanupAuthority,
    pub root: PathBuf,
}

impl Workspace {
    pub fn new(tag: &str) -> Self {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let root = authority.path().unwrap();
        std::fs::create_dir(&root).unwrap();
        Self { authority, root }
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    /// The authority of the sandbox, which a child process is started under.
    pub fn authority(&self) -> &TemporaryCleanupAuthority {
        &self.authority
    }

    /// The names directly under the sandbox, sorted.
    pub fn names(&self) -> Vec<String> {
        names(&self.root)
    }
}

fn spawn_locker(
    authority: &TemporaryCleanupAuthority,
    file: &Path,
    hold: Option<(&Path, &Path)>,
) -> RunningTemporaryProcess {
    let exe = std::env::current_exe().unwrap();
    RunningTemporaryProcess::spawn(authority, |_| {
        let mut command = std::process::Command::new(exe);
        command
            .args([
                "--exact",
                "backup_support::locker_child_entrypoint",
                "--nocapture",
            ])
            .env("GRAX_LOCKER_FILE", file)
            .stdout(std::process::Stdio::null());
        if let Some((ready, stop)) = hold {
            command
                .env("GRAX_LOCKER_READY", ready)
                .env("GRAX_LOCKER_STOP", stop);
        }
        command.spawn()
    })
    .expect("spawn locker")
}

/// Whether a child process can take the lock on the existing file `file`.
pub fn lockable(authority: &TemporaryCleanupAuthority, file: &Path) -> bool {
    match spawn_locker(authority, file, None).wait_timeout(BOUND) {
        Ok(ended) => match ended.status().code() {
            Some(ACQUIRED) => true,
            Some(REFUSED) => false,
            other => panic!("the locker ended with {other:?}"),
        },
        Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => {
            let _ = still.kill_and_wait();
            panic!("the locker did not finish within {BOUND:?}");
        }
        Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
            let _ = error.into_running().kill_and_wait();
            panic!("waiting for the locker failed");
        }
    }
}

/// Starts a child that holds the lock on the existing file `file` until [`Holder::release`],
/// with its markers in `markers`.
pub fn hold_lock(authority: &TemporaryCleanupAuthority, markers: &Path, file: &Path) -> Holder {
    std::fs::create_dir(markers).unwrap();
    let (ready, stop) = (markers.join("ready"), markers.join("stop"));
    let holder = Holder {
        child: Some(spawn_locker(authority, file, Some((&ready, &stop)))),
        stop,
    };
    let started = Instant::now();
    while !ready.exists() {
        assert!(started.elapsed() < BOUND, "the locker never took its lock");
        std::thread::sleep(Duration::from_millis(10));
    }
    holder
}

impl Workspace {
    /// The lane takes a writer within the bound, and the claim of a backup is free.
    pub fn assert_lane_free(&self, database: &Database) {
        assert_eq!(database.write_gate_waiters().foreground, 0);
        drop(
            database
                .begin_write_controlled(&CancellationToken::new(), Some(Deadline::after(BOUND)))
                .unwrap(),
        );
    }
}

/// A child process holding a lock; it is killed and reaped if the test ends first.
pub struct Holder {
    child: Option<RunningTemporaryProcess>,
    stop: PathBuf,
}

impl Holder {
    pub fn release(&mut self) {
        std::fs::write(&self.stop, b"").unwrap();
        let ended = self.child.take().unwrap().wait_timeout(BOUND);
        assert!(ended.is_ok_and(|ended| ended.status().success()));
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            let _ = child.kill_and_wait();
        }
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        // Removed only once no child of this sandbox is unconfirmed: the authority refuses while
        // a child's termination has not been observed.
        if matches!(
            self.authority.checked_cleanup(),
            Err(StorageError::DatabaseBusy { .. })
        ) {
            return;
        }
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.authority.checked_cleanup();
    }
}

/// What a store reads before a route and must read after it: a snapshot, a half-consumed cursor
/// on it, the rows and the count of open snapshots.
pub struct Baseline {
    snapshot: SnapshotRead,
    cursor: Box<dyn Iterator<Item = Result<u64, StorageError>>>,
    ids: Vec<u64>,
    rows: OwnedRows,
    reads: u64,
}

impl Baseline {
    pub fn capture(database: &Database) -> Self {
        let snapshot = database.snapshot_read().unwrap();
        let ids: Vec<u64> = snapshot
            .all_nodes_cursor(None)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let mut cursor: Box<dyn Iterator<Item = Result<u64, StorageError>>> =
            Box::new(snapshot.all_nodes_cursor(None).unwrap());
        assert_eq!(cursor.next().unwrap().unwrap(), ids[0]);
        Self {
            snapshot,
            cursor,
            ids,
            rows: database.store_rows_for_test().unwrap(),
            reads: database.open_read_txn_count(),
        }
    }

    /// The common checks after any call that failed or was refused. The source holds the same
    /// rows and read count, the snapshot and the cursor read what they read, the lane takes a
    /// writer, a child process still finds the source held, and a backup to another path works.
    pub fn assert_untouched(mut self, database: &Database, work: &Workspace) {
        self.assert_same(database);
        work.assert_lane_free(database);
        let source = work.path("source");
        let busy = contender::run_contender_at(work.authority(), CONTENDER, false, Some(&source));
        assert_eq!(busy, contender::Outcome::Busy);
        let reuse = work.path("claim-reuse");
        database.backup(&reuse).unwrap();
        grax_storage::destroy_database(&reuse).unwrap();
    }

    /// The part of the common checks that needs no other process: rows, read count, the
    /// snapshot and the half-consumed cursor.
    pub fn assert_same(&mut self, database: &Database) {
        assert_eq!(database.open_read_txn_count(), self.reads);
        assert_eq!(database.store_rows_for_test().unwrap(), self.rows);
        let again: Vec<u64> = self
            .snapshot
            .all_nodes_cursor(None)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(again, self.ids);
        let rest: Vec<u64> = self.cursor.by_ref().map(Result::unwrap).collect();
        assert_eq!(rest, self.ids[1..]);
    }
}

/// The listings of every cleanup a failed call ran, from the hook; a directory that cannot be
/// listed fails the test. Composes with a hook already set.
pub type Cleanups = Arc<Mutex<Vec<Vec<String>>>>;

pub fn watch_cleanup(probe: &mut BackupProbe) -> Cleanups {
    let seen = Cleanups::default();
    let record = Arc::clone(&seen);
    let mut inner = probe.before_cleanup.take();
    probe.before_cleanup = Some(Box::new(move |path| {
        record.lock().unwrap().push(names(path));
        if let Some(hook) = inner.as_mut() {
            hook(path);
        }
    }));
    seen
}

/// Every directory a cleanup was about to remove held no `checkpoint*` entry.
pub fn assert_flat(seen: &Cleanups, label: &str) {
    for listing in seen.lock().unwrap().iter() {
        assert!(
            !listing.iter().any(|name| name.starts_with("checkpoint")),
            "{label}: {listing:?}"
        );
    }
}

/// The absent `destination` takes `create` and then a backup, and is left absent again.
pub fn assert_reusable(database: &Database, destination: &Path) {
    assert!(!destination.exists(), "{destination:?}");
    drop(Database::create(destination).unwrap());
    grax_storage::destroy_database(destination).unwrap();
    database.backup(destination).unwrap();
    grax_storage::destroy_database(destination).unwrap();
}

/// A directory listing with the identity of every entry.
pub type Inventory = Vec<(String, u64, u64, u64, u32)>;

/// What `directory` holds as `(name, device, inode, size, mode)`, sorted: its identity, so a
/// later listing equal to it proves nothing in the directory was touched.
pub fn inventory(directory: &Path) -> Inventory {
    names(directory)
        .into_iter()
        .map(|name| {
            let status = std::fs::symlink_metadata(directory.join(&name)).unwrap();
            (
                name,
                status.dev(),
                status.ino(),
                status.len(),
                status.mode(),
            )
        })
        .collect()
}

/// The names in `directory`, sorted.
pub fn names(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A new store at `path` with a few committed rows, flushed and compacted so its data is in
/// table files and nothing waits in a memtable.
pub fn quiet_source(path: &Path) -> Database {
    let mut database = Database::create(path).unwrap();
    let props = |text: &str| BTreeMap::from([(PropKeyId(1), Value::Str(text.to_owned()))]);
    let first = database.create_node(vec![], props("first")).unwrap();
    let second = database.create_node(vec![], props("second")).unwrap();
    database
        .create_edge(first, second, RelTypeId(0), props("edge"))
        .unwrap();
    database.compact_for_test().unwrap();
    await_quiet(path);
    database
}

/// Waits until the files of the store, which the engine's background work still appends to after
/// a compaction, have kept one total size for a third of a second, so sizes read from the
/// directory stay put.
pub fn await_quiet(store: &Path) {
    // A file that compaction removes between the listing and the read counts as nothing.
    let total = || -> u64 {
        names(store)
            .iter()
            .map(|name| {
                std::fs::metadata(store.join(name)).map_or_else(
                    |error| match error.kind() {
                        std::io::ErrorKind::NotFound => 0,
                        _ => panic!("{name}: {error}"),
                    },
                    |status| status.len(),
                )
            })
            .sum()
    };
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (mut last, mut steady) = (total(), 0);
    while steady < 10 {
        assert!(
            std::time::Instant::now() < give_up,
            "the store never went quiet"
        );
        std::thread::sleep(std::time::Duration::from_millis(30));
        let now = total();
        steady = if now == last { steady + 1 } else { 0 };
        last = now;
    }
}

/// The rows of a store by family, as the store reports them.
/// The rows of a store, owned.
pub type OwnedRows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;
pub type Rows = [(&'static str, Vec<(Vec<u8>, Vec<u8>)>)];

/// The value of one `meta` row.
pub fn meta(rows: &Rows, key: &str) -> Vec<u8> {
    let (_, meta) = rows.iter().find(|(name, _)| *name == "meta").unwrap();
    let (_, value) = meta.iter().find(|(k, _)| k == key.as_bytes()).unwrap();
    value.clone()
}

/// The bytes of the files a backup counts besides the memtables: write-ahead logs, manifests,
/// option files and `CURRENT`, summed independently of the library.
pub fn log_and_manifest_bytes(store: &Path) -> u64 {
    names(store)
        .iter()
        .filter(|name| {
            name.ends_with(".log")
                || name.starts_with("MANIFEST-")
                || name.starts_with("OPTIONS-")
                || *name == "CURRENT"
        })
        .map(|name| match std::fs::symlink_metadata(store.join(name)) {
            Ok(status) => status.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => panic!("{name}: {error}"),
        })
        .sum()
}

/// What a backup must find free beyond an estimate of `estimate` bytes.
pub fn margin(estimate: u64) -> u64 {
    (estimate / 32).max(1 << 20)
}

/// One transaction of `rows` new nodes whose property text starts with `tag`; the commit's
/// sequence number.
pub fn commit_batch(database: &Database, tag: &str, rows: usize) -> u64 {
    let write = database.begin_write().unwrap();
    for row in 0..rows {
        let text = Value::Str(format!("{tag}-{row}"));
        write
            .create_node(vec![], BTreeMap::from([(PropKeyId(1), text)]))
            .unwrap();
    }
    write.commit().unwrap()
}

/// The rows a store holds without the row that names the store itself, so two stores built by
/// the same commits compare equal.
pub fn rows_without_identity(database: &Database) -> OwnedRows {
    let mut rows = database.store_rows_for_test().unwrap();
    for (name, family) in &mut rows {
        if *name == "meta" {
            family.retain(|(key, _)| key.as_slice() != M_UUID.as_bytes());
        }
    }
    rows
}

/// The oracle: a new quiet store at `path` given the same `commits` (a tag and a row count
/// each), and the rows it holds.
pub fn replay_rows(path: &Path, commits: &[(&str, usize)]) -> OwnedRows {
    let oracle = quiet_source(path);
    for (tag, rows) in commits {
        commit_batch(&oracle, tag, *rows);
    }
    rows_without_identity(&oracle)
}

/// The table files in `store`, by name.
pub fn table_files(store: &Path) -> std::collections::BTreeSet<String> {
    names(store)
        .into_iter()
        .filter(|name| name.ends_with(".sst"))
        .collect()
}

/// The device and inode of `path`, without following a link.
pub fn identity(path: &Path) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let status = std::fs::symlink_metadata(path).unwrap();
    (status.dev(), status.ino())
}

/// What `directory` holds, from `stat` alone: how many regular files, their total size and how
/// many of them are linked (more than one link, or the same file under the same name in `other`).
pub fn walk(directory: &Path, other: &Path, skip_lock: bool) -> (u64, u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let (mut files, mut bytes, mut linked) = (0, 0, 0);
    for name in names(directory) {
        if skip_lock && name == "LOCK" {
            continue;
        }
        let path = directory.join(&name);
        let status = std::fs::symlink_metadata(&path).unwrap();
        assert!(status.is_file(), "{name} is not a regular file");
        files += 1;
        bytes += status.len();
        let same = std::fs::symlink_metadata(other.join(&name))
            .is_ok_and(|twin| (twin.dev(), twin.ino()) == (status.dev(), status.ino()));
        linked += u64::from(status.nlink() > 1 || same);
    }
    (files, bytes, linked)
}

/// Reads the commit once, which the engine answers with background work on the tables, then
/// waits until the set of table files has not changed for half a second, so a set taken after
/// it is the set the engine holds when the next call begins.
pub fn settle_tables(database: &Database, store: &Path) {
    database.commit_seq().unwrap();
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (mut last, mut since) = (table_files(store), std::time::Instant::now());
    while since.elapsed() < std::time::Duration::from_millis(500) {
        assert!(
            std::time::Instant::now() < give_up,
            "the table files never settled"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
        let now = table_files(store);
        if now != last {
            (last, since) = (now, std::time::Instant::now());
        }
    }
}
